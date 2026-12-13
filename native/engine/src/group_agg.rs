use crate::aggregates::{RAW_SUM_PARTIAL, RETRACTING_DECIMAL_SUM};
use crate::expression_protocol::group_aggregate_kind;
use crate::*;
use std::collections::BTreeMap;

mod canonical;
mod collection_agg;
mod stock_bundle;
mod stock_merge;
mod stock_typed;
use collection_agg::{is_collection, CollectionState};
use stock_merge::append_group_string_caches;
mod decimal_map_order;
mod distinct;
mod distinct_retention;
pub(crate) use distinct_retention::RETAINED_DISTINCT;
use distinct_retention::{
    DistinctViewRetention, APPEND_DISTINCT, PRESERVED_DISTINCT_APPEND, PRESERVED_DISTINCT_STATE,
    RETAINED_DISTINCT_COLUMN,
};
pub(crate) mod java_map_order;
mod mapped_extreme;
mod stock_extrema;
use stock_extrema::STOCK_ABSENT_ACCUMULATOR;
mod nested_hash;
mod numeric_map_order;
mod string_map_order;
#[cfg(test)]
use decimal_map_order::DecimalMapOrder;
use java_map_order::JavaMapOrder;
use mapped_extreme::MappedExtreme;
pub(crate) use mapped_extreme::WindowExtremeAccumulator;
use numeric_map_order::NumericMapOrder;
#[cfg(test)]
mod floating_tests;
#[cfg(test)]
mod generic_distinct_tests;
mod json_agg;
mod local_single;
mod ordered_retention;
mod ordered_value;
mod percentile;
use percentile::{is_percentile, PercentileState};
mod single_append;
mod string_input;
use json_agg::{is_json_agg, JsonAggState, JsonAggregateError};
mod list_agg;
use distinct::DistinctColumn;
pub(crate) use distinct::DistinctSet;
mod values;
use list_agg::{is_list_agg, ListAggState, StringColumn};
use ordered_value::{is_ordered_value, OrderedValueState};
use values::ScalarValues;

/// Java boxed comparison for retractable extrema: NaNs share one key and signed zeros differ.
#[derive(Clone, Copy)]
pub(crate) struct OrdF64(f64);

impl OrdF64 {
    fn new(value: f64) -> Self {
        Self(value)
    }

    fn canonical(self) -> f64 {
        crate::flink_float::canonical_f64(self.0)
    }
}

impl PartialEq for OrdF64 {
    fn eq(&self, other: &Self) -> bool {
        self.canonical().to_bits() == other.canonical().to_bits()
    }
}

impl Eq for OrdF64 {}

impl PartialOrd for OrdF64 {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdF64 {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.canonical().total_cmp(&other.canonical())
    }
}

// Membership canonicalizes NaNs while the stored value retains the first payload.
impl std::hash::Hash for OrdF64 {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.canonical().to_bits().hash(state);
    }
}

/// A MIN/MAX value used as an ordered multiset key. Each aggregate only ever stores one variant (its
/// fixed value type), so the derived cross-variant ordering is never exercised.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum MinMaxKey {
    I64(i64),
    I32(i32),
    I16(i16),
    I8(i8),
    F64(OrdF64),
    F32(OrdF64),
    // A DECIMAL extreme as its unscaled i128. All values of one aggregate share a scale, so ordering
    // the raw i128 is the decimal ordering; the precision/scale are restored from the result type on
    // emit (the key carries only the value, since the fold path has no precision/scale).
    Decimal128(i128),
    // A string extreme. Rust's String ordering is UTF-8 byte-lexicographic, matching Flink's
    // BinaryStringData byte comparison (its common binary path) — see divergences/07 for the
    // supplementary-plane edge where Flink's materialized-Java-object path would differ.
    Str(String),
    // i128 nanoseconds cover the complete Flink i64-millisecond range without truncation.
    Timestamp(i128),
    Date(i32),
    Time(i32),
    Boolean(bool),
}

impl MinMaxKey {
    fn of(num: Num) -> Self {
        match num {
            Num::Timestamp(value) => Self::Timestamp(value.nanos()),
            Num::I64(v) => MinMaxKey::I64(v),
            Num::I32(v) => MinMaxKey::I32(v),
            Num::I16(v) => MinMaxKey::I16(v),
            Num::I8(v) => MinMaxKey::I8(v),
            Num::F64(v) => MinMaxKey::F64(OrdF64::new(v)),
            Num::I128(v) => MinMaxKey::Decimal128(v),
            Num::F32(v) => MinMaxKey::F32(OrdF64::new(v as f64)),
        }
    }

    fn from_scalar(scalar: &ScalarValue) -> Self {
        match scalar {
            ScalarValue::Date32(Some(v)) => MinMaxKey::Date(*v),
            ScalarValue::Time32Millisecond(Some(v)) => MinMaxKey::Time(*v),
            ScalarValue::Boolean(Some(v)) => MinMaxKey::Boolean(*v),
            ScalarValue::Int64(Some(v)) => MinMaxKey::I64(*v),
            ScalarValue::Int32(Some(v)) => MinMaxKey::I32(*v),
            ScalarValue::Int16(Some(v)) => MinMaxKey::I16(*v),
            ScalarValue::Int8(Some(v)) => MinMaxKey::I8(*v),
            ScalarValue::Float64(Some(v)) => MinMaxKey::F64(OrdF64::new(*v)),
            ScalarValue::Float32(Some(v)) => MinMaxKey::F32(OrdF64::new(*v as f64)),
            ScalarValue::Decimal128(Some(v), _, _) => MinMaxKey::Decimal128(*v),
            ScalarValue::Utf8(Some(v))
            | ScalarValue::LargeUtf8(Some(v))
            | ScalarValue::Utf8View(Some(v)) => MinMaxKey::Str(v.clone()),
            value if streamfusion_bridge::timestamp::is_timestamp(&value.data_type()) => {
                let array = value.to_array().expect("timestamp extreme array");
                let column =
                    streamfusion_bridge::timestamp::TimestampColumn::try_new(array.as_ref())
                        .expect("timestamp extreme column");
                MinMaxKey::Timestamp(column.value(0).expect("timestamp extreme value").nanos())
            }
            other => panic!("unexpected MIN/MAX value scalar: {other:?}"),
        }
    }

    /// Rebuilds the scalar; a decimal extreme takes its precision/scale from `result_type`.
    fn scalar(&self, result_type: &DataType) -> ScalarValue {
        match self {
            MinMaxKey::Date(v) => ScalarValue::Date32(Some(*v)),
            MinMaxKey::Time(v) => ScalarValue::Time32Millisecond(Some(*v)),
            MinMaxKey::Boolean(v) => ScalarValue::Boolean(Some(*v)),
            MinMaxKey::I64(v) => ScalarValue::Int64(Some(*v)),
            MinMaxKey::I32(v) => ScalarValue::Int32(Some(*v)),
            MinMaxKey::I16(v) => ScalarValue::Int16(Some(*v)),
            MinMaxKey::I8(v) => ScalarValue::Int8(Some(*v)),
            MinMaxKey::F64(v) => ScalarValue::Float64(Some(v.0)),
            MinMaxKey::F32(v) => ScalarValue::Float32(Some(v.0 as f32)),
            MinMaxKey::Decimal128(v) => match result_type {
                DataType::Decimal128(p, s) => ScalarValue::Decimal128(Some(*v), *p, *s),
                other => panic!("decimal MIN/MAX result type must be Decimal128, got {other:?}"),
            },
            MinMaxKey::Str(v) => ScalarValue::Utf8(Some(v.clone())),
            MinMaxKey::Timestamp(v) => {
                ScalarValue::Struct(Arc::new(streamfusion_bridge::timestamp::timestamp_array([
                    Some(
                        streamfusion_bridge::timestamp::TimestampValue::from_nanos(*v)
                            .expect("timestamp extreme range"),
                    ),
                ])))
            }
        }
    }
}

/// Records a touched multiset element into an armed journal (no-op when disarmed). The journal is
/// boxed so a disarmed (memory-backend) aggregate pays one pointer, keeping the enum's layout —
/// and every running-only fold's cache footprint — what it was before journals existed.
fn note<T: std::hash::Hash + Eq + Clone>(journal: &mut Option<Box<ahash::HashSet<T>>>, key: &T) {
    if let Some(journal) = journal {
        if !journal.contains(key) {
            journal.insert(key.clone());
        }
    }
}

#[cfg(test)]
mod distinct_set_tests {
    use super::*;

    #[test]
    fn shared_filter_transitions_retain_zero_entries_in_merged_array_views() {
        let mut buffer = NumericViewBuffer::new(&DataType::Float64);
        let one = ScalarValue::Float64(Some(1.0));
        let two = ScalarValue::Float64(Some(2.0));
        let null = ScalarValue::Float64(None);
        buffer.merge_entry(&one, &[(0, 1), (1, 0)]);
        buffer.merge_entry(&two, &[(0, 0), (1, 1)]);
        buffer.merge_entry(&null, &[(0, 1), (1, 0)]);
        buffer.merge_entry(&one, &[(0, -1), (1, 1)]);
        buffer.merge_entry(&null, &[(0, -1), (1, 1)]);
        assert_eq!(
            buffer.order.iter().collect::<Vec<_>>(),
            vec![one.clone(), two.clone(), null.clone()]
        );
        buffer.merge_entry(&one, &[(0, 0), (1, -1)]);
        buffer.merge_entry(&one, &[(0, 1), (1, 0)]);
        assert_eq!(
            buffer.order.iter().collect::<Vec<_>>(),
            vec![one, two, null]
        );
    }

    #[test]
    fn decimal_view_repeated_counts_preserve_null_and_filtered_arrival_order() {
        let mut buffer = NumericViewBuffer::new(&DataType::Decimal128(38, 0));
        let mut expected = DecimalMapOrder::new(0);
        for (value, count) in [
            (Some(5), 0),
            (Some(8), 1),
            (Some(5), 3),
            (None, 0),
            (Some(8), 0),
            (Some(8), 2),
            (Some(11), -1),
            (Some(11), 4),
        ] {
            expected.insert_optional(value);
            buffer.merge_entry(
                &ScalarValue::Decimal128(value, 38, 0),
                &[(0, count), (1, i64::from(count == 0))],
            );
            assert_eq!(
                buffer.order.iter().collect::<Vec<_>>(),
                expected
                    .iter()
                    .map(|value| ScalarValue::Decimal128(value, 38, 0))
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(buffer.counts[0].as_ref().unwrap().len(), 3);
        assert_eq!(
            buffer.counts[0]
                .as_ref()
                .unwrap()
                .scalar_count(&ScalarValue::Decimal128(Some(5), 38, 0)),
            3
        );
        assert_eq!(
            buffer.counts[0]
                .as_ref()
                .unwrap()
                .scalar_count(&ScalarValue::Decimal128(Some(8), 38, 0)),
            3
        );
        assert_eq!(
            buffer.counts[0]
                .as_ref()
                .unwrap()
                .scalar_count(&ScalarValue::Decimal128(Some(11), 38, 0)),
            3
        );
    }

    #[test]
    fn nan_payloads_share_counts_through_merge_restore_and_retraction() {
        for (datatype, first, second, zero, negative_zero) in [
            (
                DataType::Float64,
                ScalarValue::Float64(Some(f64::from_bits(0x7ff8000000000001))),
                ScalarValue::Float64(Some(f64::from_bits(0xfff8000000000002))),
                ScalarValue::Float64(Some(0.0)),
                ScalarValue::Float64(Some(-0.0)),
            ),
            (
                DataType::Float32,
                ScalarValue::Float32(Some(f32::from_bits(0x7fc00001))),
                ScalarValue::Float32(Some(f32::from_bits(0xffc00002))),
                ScalarValue::Float32(Some(0.0)),
                ScalarValue::Float32(Some(-0.0)),
            ),
        ] {
            let mut set = DistinctSet::new(&datatype);
            assert!(set.add_scalar(first.clone()));
            assert!(!set.add_scalar_n(second.clone(), 2));
            assert_eq!(set.len(), 1);
            let mut restored = DistinctSet::new(&datatype);
            for (value, count) in set.scalar_entries() {
                restored.insert_restored(value, count);
            }
            assert!(!restored.remove_scalar(&second));
            assert!(!restored.remove_scalar(&first));
            assert!(restored.remove_scalar(&second));
            assert!(restored.is_empty());
            assert!(restored.add_scalar(zero));
            assert!(restored.add_scalar(negative_zero));
            assert_eq!(restored.len(), 2);
        }
    }

    #[test]
    fn planner_default_i64_set_promotes_for_time_values() {
        let one = ScalarValue::Time32Second(Some(1));
        let two = ScalarValue::Time32Second(Some(2));
        let mut set = DistinctSet::new(&DataType::Int64);

        assert!(set.add_scalar(one.clone()));
        assert!(!set.add_scalar(one.clone()));
        assert!(set.add_scalar(two));
        assert_eq!(set.len(), 2);
        assert!(!set.remove_scalar(&one));
        assert!(set.remove_scalar(&one));
        assert_eq!(set.len(), 1);

        let mut restored = DistinctSet::new(&DataType::Int64);
        restored.insert_restored(ScalarValue::Time32Second(Some(3)), 2);
        assert_eq!(restored.len(), 1);
    }
}

fn group_partial_map(column: &ArrayRef) -> &arrow::array::ListArray {
    let map = match column.as_any().downcast_ref::<arrow::array::StructArray>() {
        Some(accumulator) if accumulator.num_columns() == 3 => accumulator.column(2),
        _ => column,
    };
    map.as_any()
        .downcast_ref::<arrow::array::ListArray>()
        .expect("aggregate map partial")
}

/// Per-(key, aggregate) state. SUM and COUNT fold/retract a single running value (SUM also keeps a
/// non-null count so it reports NULL once fully retracted). Retracting MIN/MAX cannot use a single
/// value, so they keep a value→count multiset and read the extreme off its ends — what makes them
/// retractable (Flink's `*WithRetractAccumulator` uses a `MapView`; Arroyo calls this the batch state).
///
/// On the memory backend a multiset is fully resident. On a per-element persistent backend
/// (journal armed) the resident multiset is a PARTIAL view — exactly the elements the bundle's
/// batches touch, point-read from the store — so every aggregate also maintains the running value
/// its emit needs (the distinct cardinality, the SUM(DISTINCT) fold, the current extreme), which
/// the backend persists in the main row.
#[derive(Clone)]
pub(crate) enum GroupAggState {
    Mapped(Box<MappedExtreme>),
    Collection(Box<CollectionState>),
    Percentile(Box<PercentileState>),
    Json(Box<JsonAggState>),
    List(ListAggState),
    Ordered(OrderedValueState),
    Running {
        agg: RunningAgg,
        non_null: i64,
    },
    Extremes {
        is_min: bool,
        counts: BTreeMap<MinMaxKey, i64>,
        // Change journal for a per-element persistent backend (see DistinctSet's journal field).
        // Armed also means partial-view mode: retracted-to-zero entries stay as tombstones (the
        // committed row still exists until the bundle commit) and `extreme` drives the emit.
        journal: Option<Box<ahash::HashSet<MinMaxKey>>>,
        // Partial-view mode: the current live extreme (`None` = empty multiset), maintained
        // incrementally and persisted in the main row. Unused on the memory backend, whose full
        // multiset answers the emit directly.
        extreme: Option<MinMaxKey>,
        // Partial-view mode: a retraction removed the current extreme; the backend must reseek
        // the committed table before the next emit.
        stale: bool,
    },
    // COUNT(DISTINCT x): a value→multiplicity map (Flink's DistinctAccumulator MapView) plus the
    // running number of live entries; a value's multiplicity tracks how many input rows carry it so
    // a retraction removes it only when the last one is retracted. Nulls are never inserted.
    Distinct {
        set: DistinctSet,
        live: i64,
    },
    // SUM/AVG(DISTINCT x): a value→multiplicity map plus a running accumulator folded when a value
    // enters the set and retracted only when its last occurrence leaves — Flink's DistinctAccumulator
    // wrapping the SUM accumulator, kept incremental so the emit stays O(1).
    DistinctRunning {
        counts: DistinctSet,
        agg: RunningAgg,
        live: i64,
    },
}

pub(crate) fn emit_running(agg: &RunningAgg, count: i64, result_type: &DataType) -> ScalarValue {
    match agg {
        // AVG partials carry an accumulator, not an evaluated result. A -U/+U bundle
        // can have a zero net count but a nonzero sum adjustment for the global merge.
        RunningAgg::Count(_)
        | RunningAgg::ZeroSumInt { .. }
        | RunningAgg::ZeroSumF32(_)
        | RunningAgg::ZeroSumF64(_)
        | RunningAgg::AvgPartialSumInt(_)
        | RunningAgg::AvgPartialSumFloat(_)
        | RunningAgg::AvgPartialSumDecimal { .. } => agg.emit(),
        _ if count == 0 => null_scalar(result_type),
        // AVG divides the running sum by the live non-null count, truncating toward zero for an
        // integer result (Flink's div) and casting back to the input type — see AvgAggFunction.
        RunningAgg::AvgInt { sum, result } => integer_average(*sum, count, result),
        RunningAgg::AvgFloat { sum, result } => avg_float_scalar(*sum / count as f64, result),
        // Decimal AVG divides with Flink's exact decimal division (38-significant-digit
        // quotient, HALF_UP) and reports DECIMAL(38, max(6, s)) — findAvgAggType's type. An
        // overflowed sum reports NULL, like SUM.
        RunningAgg::AvgDecimal {
            sum,
            scale,
            overflow,
        } => {
            let result_scale = (*scale).max(6);
            if *overflow {
                ScalarValue::Decimal128(None, 38, result_scale)
            } else {
                let (unscaled, qscale) = quotient_38_digits(*sum, *scale, count as i128, 0);
                ScalarValue::Decimal128(
                    rescale_half_up(unscaled, qscale, 38, result_scale),
                    38,
                    result_scale,
                )
            }
        }
        _ => agg.emit(),
    }
}

impl GroupAggState {
    fn new(kind: i64, value_type: &DataType) -> Self {
        match kind {
            group_aggregate_kind::PERCENTILE | group_aggregate_kind::PERCENTILE_ARRAY => {
                Self::Percentile(Box::default())
            }
            group_aggregate_kind::COLLECT
                ..=group_aggregate_kind::ARRAY_AGG_DISTINCT_IGNORE_NULLS => {
                Self::Collection(Box::new(CollectionState::new(kind, value_type)))
            }
            group_aggregate_kind::MIN_MAPPED_PARTIAL | group_aggregate_kind::MAX_MAPPED_PARTIAL => {
                Self::Mapped(Box::new(MappedExtreme::new(
                    kind == group_aggregate_kind::MIN_MAPPED_PARTIAL,
                )))
            }
            group_aggregate_kind::JSON_ARRAY_ABSENT_ON_NULL
                ..=group_aggregate_kind::JSON_OBJECT_LEGACY_NULL_ON_NULL
            | group_aggregate_kind::JSON_OBJECT_MERGE_ABSENT_ON_NULL
                ..=group_aggregate_kind::JSON_OBJECT_MERGE_LEGACY_NULL_ON_NULL => {
                Self::Json(Box::new(JsonAggState::new(kind)))
            }
            group_aggregate_kind::LISTAGG_APPEND
            | group_aggregate_kind::LISTAGG_RETRACT
            | group_aggregate_kind::LISTAGG_DISTINCT_APPEND
            | group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
            | group_aggregate_kind::LISTAGG_MERGE
            | group_aggregate_kind::LISTAGG_MERGE_WITH_SEPARATOR => {
                Self::List(ListAggState::new(kind))
            }
            group_aggregate_kind::FIRST_VALUE_APPEND..=group_aggregate_kind::LAST_VALUE_RETRACT
            | group_aggregate_kind::FIRST_VALUE_DISTINCT
                ..=group_aggregate_kind::SINGLE_VALUE_COUNT => {
                Self::Ordered(OrderedValueState::new(kind, value_type))
            }
            group_aggregate_kind::MIN => GroupAggState::Extremes {
                is_min: true,
                counts: BTreeMap::new(),
                journal: None,
                extreme: None,
                stale: false,
            }, // MIN
            group_aggregate_kind::MAX => GroupAggState::Extremes {
                is_min: false,
                counts: BTreeMap::new(),
                journal: None,
                extreme: None,
                stale: false,
            }, // MAX
            group_aggregate_kind::COUNT_DISTINCT => GroupAggState::Distinct {
                set: DistinctSet::new(value_type),
                live: 0,
            }, // COUNT(DISTINCT)
            // DISTINCT wraps the ordinary SUM/AVG accumulator and folds only set transitions.
            group_aggregate_kind::SUM_DISTINCT
            | group_aggregate_kind::AVG_DISTINCT
            | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
            | group_aggregate_kind::SUM_ZERO_DISTINCT => GroupAggState::DistinctRunning {
                counts: DistinctSet::new(value_type),
                agg: RunningAgg::new(kind, value_type),
                live: 0,
            },
            _ => GroupAggState::Running {
                agg: RunningAgg::new(kind, value_type),
                non_null: 0,
            },
        }
    }

    fn string_cache(&self) -> Option<Arc<[u16]>> {
        match self {
            Self::Running {
                agg: RunningAgg::OverStringValue { java_utf16, .. },
                ..
            } => java_utf16.clone(),
            _ => None,
        }
    }

    fn clear_string_cache(&mut self) {
        if let Self::Running {
            agg: RunningAgg::OverStringValue { java_utf16, .. },
            ..
        } = self
        {
            *java_utf16 = None;
        }
    }

    fn accumulate_string(&mut self, candidate: &str, cache: Option<&[u16]>) {
        let GroupAggState::Running {
            agg:
                RunningAgg::OverStringValue {
                    value,
                    java_utf16,
                    kind,
                },
            non_null,
        } = self
        else {
            unreachable!("running string extreme")
        };
        assert!(
            matches!(
                *kind,
                group_aggregate_kind::MIN_APPEND | group_aggregate_kind::MAX_APPEND
            ),
            "append string extreme kind"
        );
        if value.as_deref().is_none_or(|current| {
            let order = match (cache, java_utf16.as_deref()) {
                (Some(candidate), Some(current)) => candidate.cmp(current),
                _ => candidate.cmp(current),
            };
            if *kind == group_aggregate_kind::MIN_APPEND {
                order.is_lt()
            } else {
                order.is_gt()
            }
        }) {
            *value = Some(Arc::from(candidate));
            *java_utf16 = cache.map(Arc::from);
        }
        *non_null = non_null.wrapping_add(1);
    }

    fn accumulate_typed_extreme(&mut self, column: &ArrayRef, row: usize, cache: Option<&[u16]>) {
        if matches!(
            column.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            let strings = StringColumn::new(column);
            let candidate = strings.at(row).expect("non-null running string");
            self.accumulate_string(candidate, cache);
            return;
        }
        let value = match column.data_type() {
            DataType::Date32 => column
                .as_any()
                .downcast_ref::<arrow::array::Date32Array>()
                .unwrap()
                .value(row),
            DataType::Time32(arrow::datatypes::TimeUnit::Millisecond) => column
                .as_any()
                .downcast_ref::<arrow::array::Time32MillisecondArray>()
                .unwrap()
                .value(row),
            DataType::Boolean => i32::from(
                column
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(row),
            ),
            _ => unreachable!("typed running extreme column"),
        };
        self.accumulate(Num::I32(value));
    }

    fn new_local(kind: i64, value_type: &DataType, append_only: bool) -> Self {
        if matches!(
            kind,
            group_aggregate_kind::MIN_APPEND | group_aggregate_kind::MAX_APPEND
        ) && !matches!(
            value_type,
            DataType::Utf8
                | DataType::Int64
                | DataType::Int32
                | DataType::Int16
                | DataType::Int8
                | DataType::Float64
                | DataType::Float32
                | DataType::Date32
                | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                | DataType::Boolean
        ) {
            return Self::new(kind - 9, value_type);
        }
        // The local half of an insert-only two-phase aggregate never retracts its inputs. Its
        // fixed-width MIN/MAX partial therefore needs one value, not the global/retracting multiset.
        let running_extreme = append_only
            && matches!(kind, group_aggregate_kind::MIN | group_aggregate_kind::MAX)
            && matches!(
                value_type,
                DataType::Int64
                    | DataType::Int32
                    | DataType::Int16
                    | DataType::Int8
                    | DataType::Float64
                    | DataType::Float32
                    | DataType::Date32
                    | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                    | DataType::Boolean
            );
        if running_extreme {
            GroupAggState::Running {
                agg: RunningAgg::new(kind + 9, value_type),
                non_null: 0,
            }
        } else {
            Self::new(kind, value_type)
        }
    }

    fn merge_extreme_delta(&mut self, key: MinMaxKey, delta: i64, retain_negative: bool) {
        let Self::Extremes {
            is_min,
            counts,
            journal,
            extreme,
            stale,
        } = self
        else {
            unreachable!("extreme delta requires a multiset")
        };
        let next = counts.get(&key).copied().unwrap_or(0).wrapping_add(delta);
        note(journal, &key);
        if next == 0 || next < 0 && !retain_negative {
            if journal.is_some() {
                counts.insert(key.clone(), 0);
                if !*stale && extreme.as_ref() == Some(&key) {
                    *extreme = None;
                    *stale = true;
                }
            } else {
                counts.remove(&key);
            }
        } else {
            if next > 0
                && journal.is_some()
                && !*stale
                && extreme
                    .as_ref()
                    .map_or(true, |old| if *is_min { key < *old } else { key > *old })
            {
                *extreme = Some(key.clone());
            }
            counts.insert(key, next);
        }
    }

    /// Adds one occurrence of a MIN/MAX extreme to the multiset, maintaining the partial-view
    /// running extreme when the journal is armed.
    fn accumulate_extreme_key(&mut self, key: MinMaxKey) {
        match self {
            GroupAggState::Extremes {
                is_min,
                counts,
                journal,
                extreme,
                stale,
            } => {
                if journal.is_some() && !*stale {
                    let better =
                        extreme
                            .as_ref()
                            .map_or(true, |e| if *is_min { key < *e } else { key > *e });
                    if better {
                        *extreme = Some(key.clone());
                    }
                }
                note(journal, &key);
                *counts.entry(key).or_insert(0) += 1;
            }
            _ => unreachable!("accumulate_extreme on a non-extremes aggregate"),
        }
    }

    /// Removes one occurrence of a MIN/MAX extreme. In partial-view mode a zeroed entry stays as a
    /// tombstone overriding its committed row, and removing the current extreme marks it stale for
    /// the backend's committed-table reseek.
    fn retract_extreme_key(&mut self, key: MinMaxKey) {
        match self {
            GroupAggState::Extremes {
                counts,
                journal,
                extreme,
                stale,
                ..
            } => {
                note(journal, &key);
                if let Some(count) = counts.get_mut(&key) {
                    if *count > 0 {
                        *count -= 1;
                        if *count == 0 {
                            if journal.is_some() {
                                if !*stale && extreme.as_ref() == Some(&key) {
                                    *extreme = None;
                                    *stale = true;
                                }
                            } else {
                                counts.remove(&key);
                            }
                        }
                    }
                }
            }
            _ => unreachable!("retract_extreme on a non-extremes aggregate"),
        }
    }

    fn accumulate(&mut self, value: Num) {
        match self {
            GroupAggState::Running { agg, non_null } => {
                agg.fold(value);
                *non_null = non_null.wrapping_add(1);
            }
            GroupAggState::Extremes { .. } => self.accumulate_extreme_key(MinMaxKey::of(value)),
            GroupAggState::Mapped(_)
            | GroupAggState::Collection(_)
            | GroupAggState::Json(_)
            | GroupAggState::Percentile(_)
            | GroupAggState::List(_)
            | GroupAggState::Ordered(_)
            | GroupAggState::Distinct { .. }
            | GroupAggState::DistinctRunning { .. } => {
                unreachable!("distinct folds a scalar, not a Num")
            }
        }
    }

    /// Folds one two-phase AVG partial pair: the pre-summed sum partial and the partial's non-null
    /// count (instead of +1 per row). The state is the ordinary AVG state, so the emit (divide,
    /// truncate, cast back) is byte-identical to the single-phase path.
    fn accumulate_merged(&mut self, value: Num, count: i64) {
        match self {
            GroupAggState::Running { agg, non_null } => {
                agg.fold(value);
                *non_null = non_null.wrapping_add(count);
            }
            _ => unreachable!("merged accumulate on a non-running aggregate"),
        }
    }

    /// The changelog reversal of {@link accumulate_merged} (the global's input is insert-only today;
    /// kept symmetric with the other aggregate states).
    fn retract_merged(&mut self, value: Num, count: i64) {
        match self {
            GroupAggState::Running { agg, non_null } => {
                agg.retract(value);
                *non_null = non_null.wrapping_sub(count);
            }
            _ => unreachable!("merged retract on a non-running aggregate"),
        }
    }

    /// Folds a decimal AVG partial whose bundle sum overflowed (a NULL sum at any net count): the
    /// merged sum latches NULL — sticky, the lost magnitude cannot be recovered — while the count
    /// still moves, keeping the group's live-record bookkeeping exact.
    fn merge_overflowed(&mut self, count: i64, retract: bool) {
        match self {
            GroupAggState::Running {
                agg: RunningAgg::AvgDecimal { overflow, .. },
                non_null,
            } => {
                *overflow = true;
                *non_null = if retract {
                    non_null.wrapping_sub(count)
                } else {
                    non_null.wrapping_add(count)
                };
            }
            GroupAggState::Running {
                agg: RunningAgg::SumDecimal { .. },
                non_null,
            } => {
                // SUM's merge ignores a NULL partial; its separate signed count still moves.
                *non_null = if retract {
                    non_null.wrapping_sub(count)
                } else {
                    non_null.wrapping_add(count)
                };
            }
            _ => unreachable!("a NULL sum partial is decimal-only"),
        }
    }

    fn retract(&mut self, value: Num) {
        match self {
            GroupAggState::Running { agg, non_null } => {
                agg.retract(value);
                *non_null = non_null.wrapping_sub(1);
            }
            GroupAggState::Extremes { .. } => self.retract_extreme_key(MinMaxKey::of(value)),
            GroupAggState::Mapped(_)
            | GroupAggState::Collection(_)
            | GroupAggState::Json(_)
            | GroupAggState::Percentile(_)
            | GroupAggState::List(_)
            | GroupAggState::Ordered(_)
            | GroupAggState::Distinct { .. }
            | GroupAggState::DistinctRunning { .. } => {
                unreachable!("distinct retracts a scalar, not a Num")
            }
        }
    }

    /// Adds one occurrence of a non-numeric (string) MIN/MAX extreme, read as a scalar rather than a
    /// Num (the Num path is numeric only). The multiset orders entries by `MinMaxKey`.
    fn accumulate_extreme(&mut self, value: ScalarValue) {
        self.accumulate_extreme_key(MinMaxKey::from_scalar(&value));
    }

    /// Removes one occurrence of a string MIN/MAX extreme (the changelog retraction).
    fn retract_extreme(&mut self, value: ScalarValue) {
        self.retract_extreme_key(MinMaxKey::from_scalar(&value));
    }

    /// Folds one (value, count) entry of a local bundle's distinct view into the merged set — the
    /// two-phase merge. SUM/AVG folds or retracts a value when its signed multiplicity crosses
    /// positive membership, matching the generated Flink merge.
    fn merge_distinct(&mut self, value: ScalarValue, count: i64) {
        match self {
            GroupAggState::Distinct { set, live } => {
                if set.merge_scalar_delta(&value, count) {
                    *live += if count > 0 { 1 } else { -1 };
                }
            }
            GroupAggState::DistinctRunning { counts, agg, live } => {
                let num = distinct_num(&value);
                if counts.merge_scalar_delta(&value, count) {
                    if count > 0 {
                        agg.fold(num);
                    } else {
                        agg.retract(num);
                    }
                    *live += if count > 0 { 1 } else { -1 };
                }
            }
            _ => unreachable!("distinct merge on a non-distinct aggregate"),
        }
    }

    fn forget_distinct(&mut self, value: &ScalarValue) {
        match self {
            Self::Distinct { set, .. } => set.forget_scalar(value),
            Self::DistinctRunning { counts, .. } => counts.forget_scalar(value),
            Self::Ordered(ordered) => ordered.forget_distinct(value),
            Self::Collection(collection) => collection.forget_distinct(value),
            Self::List(list) => list.forget_distinct(value),
            _ => unreachable!("retained distinct state"),
        }
    }

    fn distinct_entries(&self) -> Vec<(ScalarValue, i64)> {
        match self {
            Self::Distinct { set, .. } | Self::DistinctRunning { counts: set, .. } => {
                set.scalar_entries()
            }
            Self::Ordered(ordered) => ordered.snapshot_entries(),
            Self::Collection(collection) => collection.distinct_entries(),
            Self::List(list) => list.distinct_entries(),
            _ => unreachable!("distinct membership"),
        }
    }

    fn distinct_count(&self, value: &ScalarValue) -> i64 {
        let set = match self {
            Self::Distinct { set, .. } => set,
            Self::DistinctRunning { counts, .. } => counts,
            Self::Ordered(ordered) => return ordered.distinct_count(value),
            Self::Collection(collection) => return collection.distinct_count(value),
            Self::List(list) => return list.distinct_count(value),
            _ => unreachable!("membership on a non-distinct aggregate"),
        };
        set.scalar_count(value)
    }

    /// The current output value; SUM and MIN/MAX report NULL when they hold no live non-null input.
    fn emit(&self, result_type: &DataType) -> ScalarValue {
        match self {
            Self::Mapped(state) => state.emit(result_type),
            Self::Json(_) | Self::Percentile(_) => unreachable!("fallible aggregate output"),
            Self::Collection(state) => state.emit(result_type),
            Self::List(state) => state.emit(),
            Self::Ordered(state) => state.emit(),
            GroupAggState::Running { agg, non_null } => emit_running(agg, *non_null, result_type),
            GroupAggState::Extremes {
                is_min,
                counts,
                journal,
                extreme,
                stale,
            } => {
                // Partial view: the maintained extreme (never emitted stale — a killing retraction
                // is resolved against the committed table before any output). Memory: the full
                // multiset's ends.
                let extreme = if journal.is_some() {
                    debug_assert!(!stale, "extremes emitted before the backend reseek");
                    extreme.as_ref()
                } else if *is_min {
                    counts.keys().next()
                } else {
                    counts.keys().next_back()
                };
                extreme.map_or_else(|| null_scalar(result_type), |k| k.scalar(result_type))
            }
            // COUNT(DISTINCT) is the number of live distinct values (never NULL — empty is 0).
            GroupAggState::Distinct { set, live } => {
                // Membership TTL can forget a key without changing the cached aggregate.
                let _ = set;
                ScalarValue::Int64(Some(*live))
            }
            // SUM/AVG(DISTINCT) use distinct cardinality rather than input row count.
            GroupAggState::DistinctRunning { counts, agg, live } => {
                let _ = counts;
                emit_running(agg, *live, result_type)
            }
        }
    }

    /// Imports one blob side-batch entry — the multiset restore shared by the memory rebuild and
    /// the typed persistent import. With the journal armed (the import), every element is recorded
    /// so the import's commit writes it through, and the running extreme is established for the
    /// main row; a SUM(DISTINCT) refolds each element into its running sum either way.
    fn import_multiset_entry(&mut self, value: ScalarValue, count: i64) {
        match self {
            Self::Mapped(state) => state.import_legacy(value, count),
            Self::Collection(_) | Self::Json(_) | Self::List(_) | Self::Percentile(_) => {
                unreachable!("string aggregate has no element side table")
            }
            Self::Ordered(state) => state.restore_entry(value, count),
            GroupAggState::Extremes {
                is_min,
                counts,
                journal,
                extreme,
                stale,
            } => {
                let key = MinMaxKey::from_scalar(&value);
                if journal.is_some() && !*stale {
                    let better =
                        extreme
                            .as_ref()
                            .map_or(true, |e| if *is_min { key < *e } else { key > *e });
                    if better {
                        *extreme = Some(key.clone());
                    }
                }
                note(journal, &key);
                counts.insert(key, count);
            }
            GroupAggState::Distinct { set, live } => {
                set.insert_imported(value, count);
                *live += i64::from(count > 0);
            }
            GroupAggState::DistinctRunning { counts, agg, live } => {
                if count > 0 {
                    agg.fold(distinct_num(&value));
                }
                counts.insert_imported(value, count);
                *live += i64::from(count > 0);
            }
            // An insert-only MIN/MAX (kind 10/11) restoring a blob written by the retractable
            // multiset representation: fold each element back into the running extreme, counting
            // its occurrences so the NULL-when-empty emit stays exact.
            GroupAggState::Running { agg, non_null } => {
                agg.fold(distinct_num(&value));
                *non_null = non_null.wrapping_add(count);
            }
        }
    }

    /// Arms the multiset change journal for a per-element persistent backend; every later
    /// accumulate/retract records the touched element so the bundle commit writes only what moved,
    /// and the resident multiset becomes a partial view (see the enum doc).
    #[cfg(feature = "rocksdb-state")]
    fn arm_multiset_journal(&mut self) {
        match self {
            GroupAggState::Extremes { journal, .. } => *journal = Some(Box::default()),
            GroupAggState::Distinct { set, .. } => set.arm_journal(),
            GroupAggState::DistinctRunning { counts, .. } => counts.arm_journal(),
            GroupAggState::Mapped(mapped) => mapped.arm_journal(),
            GroupAggState::Collection(_)
            | GroupAggState::Json(_)
            | GroupAggState::Percentile(_)
            | GroupAggState::List(_)
            | GroupAggState::Ordered(_)
            | GroupAggState::Running { .. } => {}
        }
    }

    /// Hydrates one point-read committed element into the partial view. The running values (live
    /// count, distinct sum, extreme) come from the main row, so nothing is refolded here.
    #[cfg(feature = "rocksdb-state")]
    fn restore_multiset_entry(&mut self, value: ScalarValue, count: i64) {
        match self {
            GroupAggState::Extremes { counts, .. } => {
                counts.insert(MinMaxKey::from_scalar(&value), count);
            }
            GroupAggState::Distinct { set, .. } => set.insert_restored(value, count),
            GroupAggState::DistinctRunning { counts, .. } => counts.insert_restored(value, count),
            GroupAggState::Mapped(_)
            | GroupAggState::Collection(_)
            | GroupAggState::Json(_)
            | GroupAggState::Percentile(_)
            | GroupAggState::List(_)
            | GroupAggState::Ordered(_)
            | GroupAggState::Running { .. } => {
                unreachable!("multiset restore on an aggregate without a multiset")
            }
        }
    }

    /// Drains the journal into (element, live multiplicity) pairs; `None` marks a persistent-row
    /// delete (an extremes tombstone drains as a delete). `element_type` restores a decimal
    /// extreme's precision/scale.
    #[cfg(feature = "rocksdb-state")]
    fn drain_multiset_changes(
        &mut self,
        element_type: &DataType,
    ) -> Vec<(ScalarValue, Option<i64>)> {
        match self {
            GroupAggState::Extremes {
                counts, journal, ..
            } => journal.as_mut().map_or_else(Vec::new, |journal| {
                journal
                    .drain()
                    .map(|key| {
                        let count = counts.get(&key).copied().filter(|count| *count > 0);
                        let value = key.scalar(element_type);
                        let element = crate::flink_float::canonical_scalar(&value).unwrap_or(value);
                        (element, count)
                    })
                    .collect()
            }),
            GroupAggState::Distinct { set, .. } => set.drain_journal(),
            GroupAggState::DistinctRunning { counts, .. } => counts.drain_journal(),
            GroupAggState::Mapped(mapped) => mapped.drain_changes(element_type),
            GroupAggState::Collection(_)
            | GroupAggState::Json(_)
            | GroupAggState::Percentile(_)
            | GroupAggState::List(_)
            | GroupAggState::Ordered(_)
            | GroupAggState::Running { .. } => {
                unreachable!("multiset drain on an aggregate without a multiset")
            }
        }
    }

    /// Whether a retraction this bundle removed the current extreme, so the backend must reseek
    /// the committed table before the next emit.
    #[cfg(feature = "rocksdb-state")]
    fn multiset_extreme_stale(&self) -> bool {
        matches!(self, GroupAggState::Extremes { stale: true, .. })
            || matches!(self, GroupAggState::Mapped(mapped) if mapped.needs_reseek())
    }

    /// Re-establishes a killed extreme: the best of the resident live elements and the committed
    /// elements the backend feeds in extreme order. A resident entry — including this bundle's
    /// zeroed tombstones — overrides its committed row, so the first committed element not
    /// resident is the committed side's candidate.
    #[cfg(feature = "rocksdb-state")]
    fn resolve_multiset_extreme(
        &mut self,
        committed: &mut dyn FnMut() -> Result<Option<ScalarValue>, DataFusionError>,
    ) -> Result<(), DataFusionError> {
        if let GroupAggState::Mapped(mapped) = self {
            return mapped.resolve(committed);
        }
        let GroupAggState::Extremes {
            is_min,
            counts,
            extreme,
            stale,
            ..
        } = self
        else {
            unreachable!("extreme resolution on a non-extremes aggregate")
        };
        let resident = if *is_min {
            counts.iter().find(|(_, count)| **count > 0)
        } else {
            counts.iter().rev().find(|(_, count)| **count > 0)
        };
        let mut best = resident.map(|(key, _)| key.clone());
        while let Some(scalar) = committed()? {
            let key = MinMaxKey::from_scalar(&scalar);
            if counts.contains_key(&key) {
                continue;
            }
            best = match best.take() {
                None => Some(key),
                Some(current) if (*is_min && key < current) || (!*is_min && key > current) => {
                    Some(key)
                }
                Some(current) => Some(current),
            };
            break;
        }
        *extreme = best;
        *stale = false;
        Ok(())
    }
}

/// Per-key accumulator state with a live record count, or a presence marker for stock append-only
/// state whose generated accumulator has no input counter.
#[derive(Clone)]
pub(crate) struct GroupKeyState {
    accumulator_present: bool,
    aggs: Vec<GroupAggState>,
    records: i64,
    /// The tuple last emitted for this group — the per-row changelog needs the pre-update value of
    /// every touched group, and caching it halves the output materialization (the q16 profile put
    /// ~half the operator in exactly that scalar build/clone churn). Snapshots omit this cache.
    /// An immediate, unfiltered single-value result also needs no duplicate tuple; when the cache
    /// is absent, the next touch reconstructs the preimage from the aggregate state.
    last_output: Option<Vec<ScalarValue>>,
    /// `scalar_row_bytes` of the cached tuple, maintained alongside it: the state measurement
    /// runs twice per touched row, and re-walking the tuple's scalars each time was a measurable
    /// slice of the accounted aggregates.
    last_output_bytes: usize,
    /// Wall-clock millis of the group's last write (Flink state TTL, `OnCreateAndWrite`); stays 0
    /// while TTL is off.
    last_write_ms: i64,
    distinct_retention: Option<Box<DistinctViewRetention>>,
}

impl GroupKeyState {
    fn retain_append_presence(&mut self) {
        self.records = 1;
        for state in &mut self.aggs {
            if let GroupAggState::Running {
                agg:
                    RunningAgg::SumI64(value) | RunningAgg::MinI64(value) | RunningAgg::MaxI64(value),
                non_null,
            } = state
            {
                let present = i64::from(value.is_some());
                if *non_null == 0 && present != 0 {
                    self.last_output = None;
                    self.last_output_bytes = 0;
                }
                *non_null = present;
            }
        }
    }
}

/// The resident default backend for the group store (see `state/` for the seam).
pub(crate) type MemoryGroupStore = crate::state::SharedMemoryStateStore<GroupKeyState>;

/// The group aggregate's persistent backend: the generic persistent store under the group row codec.

#[cfg(feature = "rocksdb-state")]
pub(crate) type RocksGroupStore = crate::state::RocksStore<GroupStateCodec>;

/// The group aggregate's value codec for the persistent store: one row per group holding the live
/// record count and each aggregate's `(state scalar, non-null count)` pair. A
/// MIN/MAX-with-retraction or DISTINCT aggregate's multiset rides companion element tables (one
/// per such aggregate); its main-row slot carries the running value the emit needs — the distinct
/// cardinality, the SUM(DISTINCT) fold (with the cardinality in the count slot), or the current
/// extreme — so a bundle hydrates only the elements it touches, never the whole multiset.
#[cfg(feature = "rocksdb-state")]
#[derive(Clone)]
pub(crate) struct GroupStateCodec {
    kinds: Vec<i64>,
    value_types: Vec<DataType>,
    state_types: Vec<DataType>,
    value_columns: Vec<i64>,
    distinct_view_columns: Vec<i64>,
    multiset_aggs: Vec<usize>,
}

#[cfg(feature = "rocksdb-state")]
impl GroupStateCodec {
    pub(crate) fn new(
        kinds: Vec<i64>,
        value_types: Vec<DataType>,
        value_columns: Vec<i64>,
        distinct_view_columns: Vec<i64>,
    ) -> Self {
        let state_types = group_state_types(&kinds, &value_types);
        let multiset_aggs: Vec<usize> = kinds
            .iter()
            .enumerate()
            .filter(|&(_, &kind)| {
                matches!(
                    kind,
                    group_aggregate_kind::MIN
                        | group_aggregate_kind::MAX
                        | group_aggregate_kind::COUNT_DISTINCT
                        | group_aggregate_kind::SUM_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                        | group_aggregate_kind::SUM_ZERO_DISTINCT
                        | group_aggregate_kind::MIN_MAPPED_PARTIAL
                        | group_aggregate_kind::MAX_MAPPED_PARTIAL
                )
            })
            .map(|(i, _)| i)
            .collect();
        let distinct_view_columns = if distinct_view_columns.is_empty() {
            vec![-1; kinds.len()]
        } else {
            distinct_view_columns
        };
        GroupStateCodec {
            kinds,
            value_types,
            state_types,
            value_columns,
            distinct_view_columns,
            multiset_aggs,
        }
    }

    /// A MIN/MAX multiset element is the aggregate's state scalar (the extreme's own type); a
    /// DISTINCT element is the distinct value itself.
    fn element_type(&self, agg: usize) -> DataType {
        match self.kinds[agg] {
            group_aggregate_kind::MIN | group_aggregate_kind::MAX => self.state_types[agg].clone(),
            _ => self.value_types[agg].clone(),
        }
    }
}

#[cfg(feature = "rocksdb-state")]
impl crate::state::RocksStateCodec for GroupStateCodec {
    type Value = GroupKeyState;
    fn supported(&self) -> bool {
        self.multiset_aggs.iter().all(|&agg| agg < u8::MAX as usize)
            && crate::state::rocks_group_supported(
                &self.kinds,
                &self.value_types,
                &self.state_types,
            )
    }
    fn preserve_expired_main(&self) -> bool {
        self.kinds.iter().any(|kind| {
            matches!(
                *kind,
                group_aggregate_kind::MIN_MAPPED_PARTIAL | group_aggregate_kind::MAX_MAPPED_PARTIAL
            )
        })
    }
    fn multiset_has_timestamps(&self, table: usize) -> bool {
        matches!(
            self.kinds[self.multiset_aggs[table]],
            group_aggregate_kind::MIN_MAPPED_PARTIAL | group_aggregate_kind::MAX_MAPPED_PARTIAL
        )
    }
    fn multiset_write_ms(&self, state: &GroupKeyState, table: usize, element: &ScalarValue) -> i64 {
        match &state.aggs[self.multiset_aggs[table]] {
            GroupAggState::Mapped(mapped) => mapped
                .entry_written(&MinMaxKey::from_scalar(element))
                .unwrap_or(0),
            _ => 0,
        }
    }
    fn restore_multiset_entry_at(
        &self,
        state: &mut GroupKeyState,
        table: usize,
        element: ScalarValue,
        count: i64,
        written: Option<i64>,
    ) {
        match &mut state.aggs[self.multiset_aggs[table]] {
            GroupAggState::Mapped(mapped) => mapped.restore_entry(element, count, written),
            aggregate => aggregate.restore_multiset_entry(element, count),
        }
    }
    fn multiset_tables(&self) -> Vec<(u8, DataType)> {
        self.multiset_aggs
            .iter()
            .map(|&agg| {
                (
                    u8::try_from(agg + 1).expect("supported companion table index"),
                    self.element_type(agg),
                )
            })
            .collect()
    }
    fn multiset_null_is_value(&self, table: usize) -> bool {
        self.kinds[self.multiset_aggs[table]] == group_aggregate_kind::COUNT_DISTINCT
    }
    fn arm_multisets(&self, state: &mut GroupKeyState) {
        for &agg in &self.multiset_aggs {
            state.aggs[agg].arm_multiset_journal();
        }
    }
    fn restore_multiset_entry(
        &self,
        state: &mut GroupKeyState,
        table: usize,
        element: ScalarValue,
        count: i64,
    ) {
        state.aggs[self.multiset_aggs[table]].restore_multiset_entry(element, count);
    }
    fn drain_multiset_changes(
        &self,
        state: &mut GroupKeyState,
        table: usize,
    ) -> Vec<(ScalarValue, Option<i64>)> {
        let agg = self.multiset_aggs[table];
        state.aggs[agg].drain_multiset_changes(&self.element_type(agg))
    }
    fn multiset_batch_elements(
        &self,
        batch: &RecordBatch,
        table: usize,
    ) -> Option<(ArrayRef, Vec<u32>)> {
        let agg = self.multiset_aggs[table];
        if self.distinct_view_columns[agg] >= 0 {
            // Two-phase distinct merge: the elements are the rows' (value, count) view entries.
            let list = group_partial_map(batch.column(self.distinct_view_columns[agg] as usize));
            let entries = list
                .values()
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .expect("distinct view entries must be structs");
            let values = crate::flink_float::canonical_array(entries.column(0));
            let mut rows = vec![u32::MAX; values.len()];
            let offsets = list.value_offsets();
            for row in 0..batch.num_rows() {
                for entry in offsets[row] as usize..offsets[row + 1] as usize {
                    rows[entry] = row as u32;
                }
            }
            return Some((values, rows));
        }
        if self.value_columns[agg] < 0 {
            return None;
        }
        let column = batch.column(self.value_columns[agg] as usize);
        let column = if matches!(
            self.kinds[agg],
            group_aggregate_kind::MIN
                | group_aggregate_kind::MAX
                | group_aggregate_kind::COUNT_DISTINCT
                | group_aggregate_kind::SUM_DISTINCT
                | group_aggregate_kind::AVG_DISTINCT
                | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                | group_aggregate_kind::SUM_ZERO_DISTINCT
        ) {
            crate::flink_float::canonical_array(column)
        } else {
            column.clone()
        };
        let rows = (0..batch.num_rows() as u32).collect();
        Some((column, rows))
    }
    fn multiset_extreme_is_min(&self, table: usize) -> bool {
        matches!(
            self.kinds[self.multiset_aggs[table]],
            group_aggregate_kind::MIN | group_aggregate_kind::MIN_MAPPED_PARTIAL
        )
    }
    fn multiset_extreme_stale(&self, state: &GroupKeyState, table: usize) -> bool {
        state.aggs[self.multiset_aggs[table]].multiset_extreme_stale()
    }
    fn resolve_multiset_extreme(
        &self,
        state: &mut GroupKeyState,
        table: usize,
        committed: &mut dyn FnMut() -> Result<Option<ScalarValue>, DataFusionError>,
    ) -> Result<(), DataFusionError> {
        state.aggs[self.multiset_aggs[table]].resolve_multiset_extreme(committed)
    }
    fn value_fields(&self) -> Vec<(String, DataType)> {
        let mut fields = vec![("records".to_string(), DataType::Int64)];
        for (i, state_type) in self.state_types.iter().enumerate() {
            fields.push((format!("s{i}"), state_type.clone()));
            fields.push((format!("n{i}"), DataType::Int64));
        }
        if self.preserve_expired_main() {
            fields.push(("accumulator_present".into(), DataType::Boolean));
        }
        fields
    }
    fn encode_columns(&self, states: &[&GroupKeyState]) -> Vec<ArrayRef> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(1 + 2 * self.state_types.len());
        columns.push(Arc::new(Int64Array::from_iter_values(
            states.iter().map(|state| state.records),
        )));
        for (i, state_type) in self.state_types.iter().enumerate() {
            // Numeric scalars stay on the stack: no per-group scalar row, transpose, or
            // intermediate Vec<ScalarValue> before Arrow's typed column builder.
            let values = states
                .iter()
                .map(|state| state.aggs[i].persisted_scalar(state_type));
            macro_rules! primitive_column {
                ($array:ty, $scalar:ident) => {
                    Arc::new(<$array>::from_iter(values.map(|value| match value {
                        ScalarValue::$scalar(value) => value,
                        _ => unreachable!("aggregate state type mismatch"),
                    }))) as ArrayRef
                };
            }
            let column = match state_type {
                DataType::Int8 => primitive_column!(Int8Array, Int8),
                DataType::Int16 => primitive_column!(Int16Array, Int16),
                DataType::Int32 => primitive_column!(Int32Array, Int32),
                DataType::Int64 => primitive_column!(Int64Array, Int64),
                DataType::Float32 => primitive_column!(Float32Array, Float32),
                DataType::Float64 => primitive_column!(arrow::array::Float64Array, Float64),
                // Keep the general converter for decimal and string states, including typed
                // NULLs and decimal precision/scale. These still avoid the per-group rows.
                _ => scalars_to_array(values.collect(), state_type),
            };
            columns.push(column);
            columns.push(Arc::new(Int64Array::from_iter_values(
                states.iter().map(|state| state.aggs[i].persisted_count()),
            )));
        }
        if self.preserve_expired_main() {
            columns.push(Arc::new(BooleanArray::from_iter(
                states.iter().map(|state| Some(state.accumulator_present)),
            )));
        }
        columns
    }
    fn decode_row(
        &self,
        columns: &[ArrayRef],
        row: usize,
    ) -> Result<GroupKeyState, DataFusionError> {
        let count = |column: usize| {
            let values = columns[column]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            if values.is_null(row) {
                0
            } else {
                values.value(row)
            }
        };
        let mut aggs = Vec::with_capacity(self.kinds.len());
        for (i, (&kind, value_type)) in self.kinds.iter().zip(&self.value_types).enumerate() {
            let scalar = ScalarValue::try_from_array(&columns[1 + 2 * i], row)?;
            let mut state = GroupAggState::new(kind, value_type);
            match &mut state {
                GroupAggState::Mapped(mapped) => {
                    mapped.restore_persisted_header(scalar, value_type)?
                }
                GroupAggState::Collection(collection) => collection.restore(scalar)?,
                GroupAggState::Json(json) => json.restore(scalar)?,
                GroupAggState::Percentile(state) => state.restore(scalar)?,
                GroupAggState::List(list) => list.restore(scalar)?,
                GroupAggState::Ordered(ordered) => ordered.restore_value(scalar, count(2 + 2 * i)),
                GroupAggState::Running { agg, non_null } => {
                    agg.restore_value(&scalar);
                    *non_null = count(2 + 2 * i);
                }
                GroupAggState::Extremes { extreme, .. } => {
                    if !scalar.is_null() {
                        *extreme = Some(MinMaxKey::from_scalar(&scalar));
                    }
                }
                GroupAggState::Distinct { live, .. } => {
                    if let ScalarValue::Int64(Some(value)) = scalar {
                        *live = value;
                    }
                }
                GroupAggState::DistinctRunning { agg, live, .. } => {
                    agg.restore_value(&scalar);
                    *live = count(2 + 2 * i);
                }
            }
            aggs.push(state);
        }
        Ok(GroupKeyState {
            accumulator_present: if self.preserve_expired_main() {
                columns
                    .last()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(row)
            } else {
                true
            },
            aggs,
            records: count(0),
            last_output: None,
            last_output_bytes: 0,
            last_write_ms: 0,
            distinct_retention: None,
        })
    }
    fn value_bytes(&self, state: &GroupKeyState) -> usize {
        group_key_state_bytes(state)
    }
    fn write_ms(&self, state: &GroupKeyState) -> i64 {
        state.last_write_ms
    }
    fn stamp_write_ms(&self, state: &mut GroupKeyState, ts_ms: i64) {
        state.last_write_ms = ts_ms;
    }
}

/// The Arrow type of each aggregate's persisted state scalar (equals the result type except AVG,
/// whose running sum is wider) — the persistent row schema and the checkpoint wire format agree.
pub(crate) fn group_state_types(kinds: &[i64], value_types: &[DataType]) -> Vec<DataType> {
    kinds
        .iter()
        .zip(value_types)
        .map(|(&kind, vt)| {
            if is_collection(kind)
                || is_list_agg(kind)
                || is_json_agg(kind)
                || is_percentile(kind)
                || matches!(
                    kind,
                    group_aggregate_kind::MIN_MAPPED_PARTIAL
                        | group_aggregate_kind::MAX_MAPPED_PARTIAL
                )
            {
                DataType::Binary
            } else if is_ordered_value(kind) {
                vt.clone()
            } else {
                RunningAgg::new(kind, vt).state_type()
            }
        })
        .collect()
}

/// A multiset's main-row slot carries only its running value and count. Its elements remain
/// in companion tables and are hydrated separately for the keys a bundle touches.
#[cfg(feature = "rocksdb-state")]
impl GroupAggState {
    fn persisted_scalar(&self, state_type: &DataType) -> ScalarValue {
        match self {
            Self::Mapped(mapped) => mapped.header(),
            Self::Collection(state) => state.snapshot(),
            Self::Json(state) => state.snapshot(),
            Self::Percentile(state) => state.snapshot(),
            Self::List(state) => state.snapshot(),
            Self::Ordered(state) => state.snapshot_value(),
            Self::Running { agg, .. } | Self::DistinctRunning { agg, .. } => agg.emit(),
            Self::Extremes { extreme, stale, .. } => {
                debug_assert!(!stale, "extremes persisted before the backend reseek");
                extreme
                    .as_ref()
                    .map_or_else(|| null_scalar(state_type), |key| key.scalar(state_type))
            }
            Self::Distinct { live, .. } => ScalarValue::Int64(Some(*live)),
        }
    }

    fn persisted_count(&self) -> i64 {
        match self {
            Self::Mapped(_) => 0,
            Self::Collection(_) | Self::Json(_) | Self::List(_) | Self::Percentile(_) => 0,
            Self::Ordered(state) => state.count(),
            Self::Running { non_null, .. } => *non_null,
            Self::DistinctRunning { live, .. } => *live,
            Self::Extremes { .. } | Self::Distinct { .. } => 0,
        }
    }
}

struct StagedGroupChange {
    old: Option<Vec<ScalarValue>>,
    string_caches: Vec<Option<Arc<[u16]>>>,
    key_batch: usize,
    key_row: usize,
}

fn staged_group_change_bytes(
    key: &ByteKey,
    old: &Option<Vec<ScalarValue>>,
    caches: &[Option<Arc<[u16]>>],
) -> usize {
    byte_key_bytes(&key.0)
        + key.len()
        + std::mem::size_of::<ByteKey>()
        + std::mem::size_of::<StagedGroupChange>()
        + old.as_ref().map_or(0, |values| scalar_row_bytes(values))
        + std::mem::size_of_val(caches)
        + caches
            .iter()
            .flatten()
            .map(|cache| cache.len() * 2 + 2 * std::mem::size_of::<usize>())
            .sum::<usize>()
}

fn ordered_distinct_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
        || matches!(data_type, DataType::Decimal128(precision, _) if *precision > 19)
}

const DISTINCT_VIEW_SOURCE: &str = "streamfusion.distinct-view-source";
const DISTINCT_VIEW_SEPARATOR: &str = "streamfusion.distinct-view-separator";

#[derive(Clone)]
struct NumericViewBuffer {
    order: NumericMapOrder,
    counts: Vec<Option<DistinctSet>>,
    separator: Option<String>,
}

impl NumericViewBuffer {
    fn new(data_type: &DataType) -> Self {
        Self {
            order: NumericMapOrder::new(data_type),
            counts: Vec::new(),
            separator: None,
        }
    }

    fn merge_entry(&mut self, value: &ScalarValue, deltas: &[(usize, i64)]) {
        for &(target, delta) in deltas {
            if self.counts.len() <= target {
                self.counts.resize_with(target + 1, || None);
            }
            let set =
                self.counts[target].get_or_insert_with(|| DistinctSet::new(self.order.data_type()));
            if value.is_null() {
                self.order.add_null_count(target, delta);
            } else {
                set.merge_scalar_delta(value, delta);
            }
        }
        let present = if value.is_null() {
            self.order.has_null_membership()
        } else {
            self.counts
                .iter()
                .flatten()
                .any(|set| set.scalar_count(value) != 0)
        };
        // Released multi-counter merge code keeps zero-count entries. Their positions affect
        // later floating folds even though they contribute no current membership.
        if present || deltas.len() > 1 {
            self.order.insert(value);
        } else {
            self.order.remove(value);
        }
    }

    fn merge_stock_entry(
        &mut self,
        value: &ScalarValue,
        memberships: &[(usize, i64)],
    ) -> Result<(), DataFusionError> {
        for &(target, membership) in memberships {
            if membership < 0 {
                return Err(DataFusionError::Execution(
                    "invalid append DISTINCT membership".into(),
                ));
            }
            if self.counts.len() <= target {
                self.counts.resize_with(target + 1, || None);
            }
            let set =
                self.counts[target].get_or_insert_with(|| DistinctSet::new(self.order.data_type()));
            if membership == 0 {
                continue;
            }
            if value.is_null() {
                if self.order.null_count(target) == 0 {
                    self.order.add_null_count(target, 1);
                }
            } else if set.scalar_count(value) == 0 {
                set.merge_scalar_delta(value, 1);
            }
            self.order.insert(value);
        }
        Ok(())
    }

    fn bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.order.bytes() - std::mem::size_of::<NumericMapOrder>()
            + self.separator.as_ref().map_or(0, String::capacity)
            + self.counts.capacity() * std::mem::size_of::<Option<DistinctSet>>()
            + self
                .counts
                .iter()
                .flatten()
                .map(DistinctSet::capacity_bytes)
                .sum::<usize>()
    }
}

fn numeric_buffers_bytes(buffers: &[Option<NumericViewBuffer>]) -> usize {
    buffers.len() * std::mem::size_of::<Option<NumericViewBuffer>>()
        + buffers
            .iter()
            .flatten()
            .map(|buffer| buffer.bytes() - std::mem::size_of::<NumericViewBuffer>())
            .sum::<usize>()
}

/// A grouping key is still a logical STRING when its Arrow storage is Binary.
fn group_key_field(batch: &RecordBatch, position: usize, column: usize) -> Field {
    let source = batch.schema_ref().field(column);
    let field = Field::new(format!("key{position}"), source.data_type().clone(), true);
    match source.metadata().get("streamfusion.logical_string") {
        Some(value) => {
            field.with_metadata([("streamfusion.logical_string".to_string(), value.clone())].into())
        }
        None => field,
    }
}

/// Non-windowed `GROUP BY` aggregation over a changelog. Holds per-key state — no windows, no
/// watermark — and processes a batch in input order like the host's per-record aggregate, so the
/// emitted change sequence matches byte for byte. Each row's `RowKind` (carried on `$row_kind$`)
/// selects accumulate (`+I`/`+U`) or retract (`-U`/`-D`); a key's first row inserts, a result change
/// retracts the previous value then appends the new (the `-U` gated on `generate_update_before`, an
/// unchanged result suppressed), and a key whose record count reaches zero is deleted (`-D`). An
/// append-only input is the same path with no retractions. SUM/COUNT retract a running value; MIN/MAX
/// retract by keeping a per-key value multiset. The emitted batch is `[key0.., result0..]` plus the
/// `$row_kind$` byte column.
pub(crate) struct GroupAggregator<S: KeyedStateStore<GroupKeyState> = MemoryGroupStore> {
    kinds: Vec<i64>,
    distinct_modes: Vec<Option<bool>>,
    preserve_distinct_state: Vec<bool>,
    value_types: Vec<DataType>,
    accumulator_types: Vec<DataType>,
    result_types: Vec<DataType>,
    // The Arrow type of each aggregate's checkpointed state scalar — equals result_types except for
    // AVG, whose snapshot stores the wider running sum (BIGINT / DOUBLE).
    state_types: Vec<DataType>,
    value_columns: Vec<i64>,
    // Per-aggregate FILTER column index (the boolean the host computes for `AGG(x) FILTER (WHERE p)`),
    // or -1 for an unfiltered aggregate. A row folds into aggregate i only when its filter is TRUE.
    filter_columns: Vec<i64>,
    // Per-aggregate count-partial column for a two-phase AVG merge (-1 otherwise): the value column
    // is then the local's pre-summed sum partial and each row bumps the count by this column.
    // Secondary argument: numeric merge count, or LISTAGG separator.
    count_columns: Vec<i64>,
    // Per-aggregate distinct-view column for a two-phase distinct merge (-1 otherwise): the column
    // carries the local bundle's (value, count) entries as a list of structs, folded into the
    // per-key distinct set with multiplicities instead of one value per row.
    distinct_view_columns: Vec<i64>,
    // The count1 partial column of a retracting two-phase merge (-1 otherwise): each row bumps the
    // key's record count by this column's value instead of ±1, so liveness (the -D on zero) follows
    // the local's netted retractions — Flink's RecordCounter over indexOfCountStar.
    record_count_column: i64,
    stock_append_only: Option<bool>,
    stock_global_merge: bool,
    global_partials: HashMap<ByteKey, Vec<GroupAggState>>,
    global_staging_bytes: usize,
    stock_extrema: bool,
    stock_distinct_counters: bool,
    key_columns: Vec<usize>,
    key_timestamp_precisions: Vec<i32>,
    generate_update_before: bool,
    // Idle-state retention millis (0 = off — Flink's default). With TTL on, a group expires
    // `ttl_ms` after its last write, and the no-change output suppression is disabled: Flink always
    // emits -U/+U under TTL to keep refreshing downstream state.
    ttl_ms: i64,
    ttl_emit_unchanged: bool,
    // When the last full expiry sweep ran; the sweep reclaims groups never touched again, once per
    // TTL period (expiry itself is enforced lazily at each touch).
    last_sweep_ms: i64,
    // Whether any aggregate keeps a retractable MIN/MAX multiset: a retraction can remove the
    // current extreme, which a partial-view backend must re-establish from its committed table
    // before the row's output (a no-op on the resident memory backend).
    has_retractable_extremes: bool,
    // The group store is keyed by Flink BinaryRow bytes. Besides giving equality the same
    // representation as the keyed exchange, this admits Arrow MAP values, which arrow-row cannot
    // encode.
    store: S,
    // Materialized once per checkpoint so the JVM can write one raw keyed-state payload per Flink
    // key group without repeatedly traversing the full native map.
    snapshot_cache: Option<GroupSnapshotCache>,
    mini_batch: bool,
    single_pending: single_append::SingleAppendBuffer,
    staged_order: Vec<ByteKey>,
    stock_bundle_capacity: usize,
    staged_changes: HashMap<ByteKey, StagedGroupChange>,
    staged_key_batches: Vec<RecordBatch>,
    staged_bytes: usize,
    numeric_views: HashMap<ByteKey, Vec<Option<NumericViewBuffer>>>,
    extreme_partials: HashMap<ByteKey, Vec<Option<MappedExtreme>>>,
    list_partials: HashMap<ByteKey, Vec<Option<ListAggState>>>,
    sum_partials: HashMap<ByteKey, Vec<Option<RunningAgg>>>,
    deferred_batches: Vec<(RecordBatch, usize)>,
    deferred_keys: HashMap<ByteKey, ()>,
    deferred_bytes: usize,
    draining_deferred: bool,
    last_input_ms: i64,
    pub(crate) memory: OperatorMemory,
}

struct GroupSnapshotCache {
    max_parallelism: usize,
    timestamp_precisions: Vec<i32>,
    snapshots: std::collections::BTreeMap<i32, Vec<u8>>,
}

/// Estimated per-entry footprint of a MIN/MAX or DISTINCT multiset node (key enum + count + node
/// overhead). String contents are under-counted by design: measuring them would make the per-row
/// state measurement O(multiset), and the estimate only has to bound growth, not audit it.
pub(crate) const MULTISET_ENTRY_BYTES: usize = 64;

/// O(1) estimated footprint of one aggregate's per-key state (multisets counted by `len`).
pub(crate) fn group_agg_state_bytes(state: &GroupAggState) -> usize {
    let inner = match state {
        GroupAggState::Collection(collection) => collection.bytes(),
        GroupAggState::Json(json) => json.bytes(),
        GroupAggState::Percentile(state) => state.bytes(),
        GroupAggState::List(list) => list.bytes() - std::mem::size_of::<ListAggState>(),
        GroupAggState::Ordered(ordered) => {
            ordered.bytes() - std::mem::size_of::<OrderedValueState>()
        }
        GroupAggState::Mapped(state) => state.bytes(),
        GroupAggState::Running {
            agg:
                RunningAgg::OverStringValue {
                    value: Some(value),
                    java_utf16,
                    ..
                },
            ..
        } => {
            value.len()
                + 2 * std::mem::size_of::<usize>()
                + java_utf16.as_ref().map_or(0, |units| {
                    units.len() * std::mem::size_of::<u16>() + 2 * std::mem::size_of::<usize>()
                })
        }
        GroupAggState::Running { .. } => 0,
        GroupAggState::Extremes { counts, .. } => counts.len() * MULTISET_ENTRY_BYTES,
        GroupAggState::Distinct { set, .. } => set.len() * MULTISET_ENTRY_BYTES,
        GroupAggState::DistinctRunning { counts, .. } => counts.len() * MULTISET_ENTRY_BYTES,
    };
    std::mem::size_of::<GroupAggState>() + inner
}

/// Estimated footprint of one group's full state (all aggregates plus the record counter).
pub(crate) fn group_key_state_bytes(state: &GroupKeyState) -> usize {
    state.aggs.iter().map(group_agg_state_bytes).sum::<usize>()
        + state.last_output_bytes
        + state
            .distinct_retention
            .as_ref()
            .map_or(0, |views| views.bytes())
        + std::mem::size_of::<GroupKeyState>()
}

struct GroupChanges {
    rows: Vec<u32>,
    results: Vec<ScalarValues>,
    kinds: Vec<i8>,
}

impl GroupChanges {
    fn push_ref(&mut self, kind: i8, row: usize, values: &[ScalarValue]) {
        self.rows.push(row as u32);
        for (column, value) in self.results.iter_mut().zip(values) {
            column.push_ref(value);
        }
        self.kinds.push(kind);
    }

    fn push(&mut self, kind: i8, row: usize, values: impl IntoIterator<Item = ScalarValue>) {
        self.rows.push(row as u32);
        for (column, value) in self.results.iter_mut().zip(values) {
            column.push(value);
        }
        self.kinds.push(kind);
    }
}

fn group_string_caches(state: Option<&GroupKeyState>, slots: &[usize]) -> Vec<Option<Arc<[u16]>>> {
    slots
        .iter()
        .map(|&slot| state.and_then(|state| state.aggs[slot].string_cache()))
        .collect()
}

fn group_row_equal(
    left: &[ScalarValue],
    right: &[ScalarValue],
    slots: &[usize],
    current: &[Option<Arc<[u16]>>],
    previous: &[Option<Arc<[u16]>>],
) -> bool {
    if slots.is_empty() {
        return crate::flink_float::record_row_equal(left, right);
    }
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .enumerate()
            .all(|(index, (left, right))| {
                if let Some(slot) = slots.iter().position(|&slot| slot == index) {
                    if let (Some(left), Some(right)) = (&current[slot], &previous[slot]) {
                        return left == right;
                    }
                }
                crate::flink_float::record_equal(left, right)
            })
}

/// A group's current output tuple (each aggregate reports NULL while it has no live input).
fn output_of(
    state: &GroupKeyState,
    result_types: &[DataType],
) -> Result<Vec<ScalarValue>, DataFusionError> {
    state
        .aggs
        .iter()
        .zip(result_types)
        .map(|(agg, rt)| match agg {
            GroupAggState::Json(json) => json.emit(),
            GroupAggState::Percentile(state) => state.emit(matches!(rt, DataType::List(_))),
            other => Ok(other.emit(rt)),
        })
        .collect()
}

/// Estimated footprint of an arrow-row byte key plus its map entry.
pub(crate) fn owned_row_bytes(row: &OwnedRow) -> usize {
    row.row().as_ref().len() + GROUP_ENTRY_OVERHEAD
}

impl GroupAggregator {
    pub(crate) fn new(
        kinds: Vec<i64>,
        value_types: Vec<i64>,
        value_columns: Vec<i64>,
        key_columns: Vec<usize>,
        generate_update_before: bool,
    ) -> Self {
        let distinct_modes = kinds
            .iter()
            .map(|kind| (kind & RETAINED_DISTINCT != 0).then_some(kind & APPEND_DISTINCT != 0))
            .collect::<Vec<_>>();
        let kinds = kinds
            .into_iter()
            .map(|kind| kind & !(RETAINED_DISTINCT | APPEND_DISTINCT))
            .collect::<Vec<_>>();
        let preserve_distinct_state = distinct_modes.iter().map(Option::is_some).collect();
        let value_types: Vec<DataType> = value_types
            .iter()
            .map(|&code| value_data_type(code))
            .collect();
        let accumulator_types = kinds
            .iter()
            .zip(&value_types)
            .map(|(&kind, ty)| ordered_value::accumulator_type(kind, ty))
            .collect();
        let result_types = kinds
            .iter()
            .zip(&value_types)
            .map(|(&kind, vt)| {
                if is_collection(kind) {
                    collection_agg::result_type(kind, vt)
                } else if is_percentile(kind) {
                    percentile::result_type(kind == group_aggregate_kind::PERCENTILE_ARRAY)
                } else if kind == group_aggregate_kind::SINGLE_VALUE_COUNT {
                    DataType::Int32
                } else if is_list_agg(kind) || is_json_agg(kind) {
                    DataType::Utf8
                } else if is_ordered_value(kind)
                    || matches!(
                        kind,
                        group_aggregate_kind::MIN_MAPPED_PARTIAL
                            | group_aggregate_kind::MAX_MAPPED_PARTIAL
                    )
                {
                    vt.clone()
                } else {
                    RunningAgg::new(kind, vt).result_type()
                }
            })
            .collect();
        let state_types = group_state_types(&kinds, &value_types);
        let filter_columns = vec![-1; kinds.len()];
        let count_columns = vec![-1; kinds.len()];
        let distinct_view_columns = vec![-1; kinds.len()];
        let has_retractable_extremes = kinds.iter().any(|kind| {
            matches!(
                *kind,
                group_aggregate_kind::MIN
                    | group_aggregate_kind::MAX
                    | group_aggregate_kind::MIN_MAPPED_PARTIAL
                    | group_aggregate_kind::MAX_MAPPED_PARTIAL
            )
        });
        GroupAggregator {
            has_retractable_extremes,
            kinds,
            distinct_modes,
            preserve_distinct_state,
            value_types,
            accumulator_types,
            result_types,
            state_types,
            value_columns,
            key_timestamp_precisions: vec![-1; key_columns.len()],
            key_columns,
            generate_update_before,
            ttl_ms: 0,
            ttl_emit_unchanged: true,
            last_sweep_ms: 0,
            store: MemoryGroupStore::default(),
            snapshot_cache: None,
            mini_batch: false,
            single_pending: single_append::SingleAppendBuffer::default(),
            staged_order: Vec::new(),
            stock_bundle_capacity: 16,
            staged_changes: HashMap::default(),
            staged_key_batches: Vec::new(),
            staged_bytes: 0,
            numeric_views: HashMap::default(),
            extreme_partials: HashMap::default(),
            list_partials: HashMap::default(),
            sum_partials: HashMap::default(),
            deferred_batches: Vec::new(),
            deferred_keys: HashMap::default(),
            deferred_bytes: 0,
            draining_deferred: false,
            last_input_ms: 0,
            filter_columns,
            count_columns,
            distinct_view_columns,
            record_count_column: -1,
            stock_append_only: None,
            stock_global_merge: false,
            global_partials: HashMap::default(),
            global_staging_bytes: 0,
            stock_extrema: false,
            stock_distinct_counters: false,
            memory: OperatorMemory::unaccounted(),
        }
    }

    /// Bounds this aggregator's state by the operator's task off-heap budget (negative =
    /// unaccounted), accounting any restored groups immediately.
    pub(crate) fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        let state: usize = self
            .store
            .iter()
            .map(|(key, state)| byte_key_bytes(&key.0) + group_key_state_bytes(state))
            .sum();
        self.memory.attach("group-aggregate", budget_bytes, state)?;
        Ok(self)
    }

    /// Moves this freshly built (empty, memory-backed) aggregator's configuration onto another
    /// state backend. Construction goes through `new` + builders first so backend choice stays
    /// orthogonal to the many aggregate-shape builders.
    pub(crate) fn with_backend<T: KeyedStateStore<GroupKeyState>>(
        self,
        store: T,
    ) -> GroupAggregator<T> {
        GroupAggregator {
            has_retractable_extremes: self.has_retractable_extremes,
            kinds: self.kinds,
            distinct_modes: self.distinct_modes,
            preserve_distinct_state: self.preserve_distinct_state,
            value_types: self.value_types,
            accumulator_types: self.accumulator_types,
            result_types: self.result_types,
            state_types: self.state_types,
            value_columns: self.value_columns,
            filter_columns: self.filter_columns,
            count_columns: self.count_columns,
            distinct_view_columns: self.distinct_view_columns,
            record_count_column: self.record_count_column,
            stock_append_only: self.stock_append_only,
            stock_global_merge: self.stock_global_merge,
            global_partials: self.global_partials,
            global_staging_bytes: self.global_staging_bytes,
            stock_extrema: self.stock_extrema,
            stock_distinct_counters: self.stock_distinct_counters,
            key_columns: self.key_columns,
            key_timestamp_precisions: self.key_timestamp_precisions,
            generate_update_before: self.generate_update_before,
            ttl_ms: self.ttl_ms,
            ttl_emit_unchanged: self.ttl_emit_unchanged,
            last_sweep_ms: self.last_sweep_ms,
            store,
            snapshot_cache: None,
            mini_batch: self.mini_batch,
            single_pending: self.single_pending,
            staged_order: self.staged_order,
            stock_bundle_capacity: self.stock_bundle_capacity,
            staged_changes: self.staged_changes,
            staged_key_batches: self.staged_key_batches,
            staged_bytes: self.staged_bytes,
            numeric_views: self.numeric_views,
            extreme_partials: self.extreme_partials,
            list_partials: self.list_partials,
            sum_partials: self.sum_partials,
            deferred_batches: self.deferred_batches,
            deferred_keys: self.deferred_keys,
            deferred_bytes: self.deferred_bytes,
            draining_deferred: self.draining_deferred,
            last_input_ms: self.last_input_ms,
            memory: self.memory,
        }
    }
}

impl<S: KeyedStateStore<GroupKeyState>> GroupAggregator<S> {
    fn distinct_arguments(&self, index: usize) -> (i64, i64) {
        (
            self.value_columns[index],
            if is_list_agg(self.kinds[index]) {
                self.count_columns.get(index).copied().unwrap_or(-1)
            } else {
                -1
            },
        )
    }

    pub(crate) fn with_mini_batch(mut self) -> Self {
        self.mini_batch = true;
        self
    }

    pub(crate) fn staged_keys(&self) -> usize {
        self.staged_order.len() + self.single_pending.rows + self.deferred_keys.len()
    }

    /// The backing store, for backend-specific control paths (checkpointing a persistent store).
    pub(crate) fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// Attaches the task off-heap budget for a backend that starts with nothing resident (a
    /// read-through store hydrates on demand; there is no restored map to pre-account).
    pub(crate) fn with_read_through_budget(
        mut self,
        budget_bytes: i64,
    ) -> Result<Self, DataFusionError> {
        self.memory.attach("group-aggregate", budget_bytes, 0)?;
        self.store.attach_memory(self.memory.state_memory());
        Ok(self)
    }

    pub(crate) fn staging_bytes(&self) -> usize {
        self.staged_bytes + self.deferred_bytes + self.global_staging_bytes
    }

    pub(crate) fn with_key_timestamp_precisions(
        mut self,
        key_timestamp_precisions: Vec<i32>,
    ) -> Self {
        self.key_timestamp_precisions = key_timestamp_precisions;
        self
    }

    /// Sets the per-aggregate FILTER columns (-1 = unfiltered). A builder so the many existing
    /// call sites that construct an unfiltered aggregator stay unchanged.
    pub(crate) fn with_filter_columns(mut self, filter_columns: Vec<i64>) -> Self {
        if !filter_columns.is_empty() {
            self.filter_columns = filter_columns;
        }
        self
    }

    /// Sets the per-aggregate two-phase AVG count-partial columns (-1 = not a merge). A builder for
    /// the same reason as {@link with_filter_columns}.
    pub(crate) fn with_count_columns(mut self, count_columns: Vec<i64>) -> Self {
        if !count_columns.is_empty() {
            self.count_columns = count_columns;
        }
        self
    }

    /// Sets the per-aggregate two-phase distinct-view columns (-1 = not a distinct merge). A builder
    /// for the same reason as {@link with_filter_columns}.
    pub(crate) fn with_distinct_view_columns(mut self, distinct_view_columns: Vec<i64>) -> Self {
        if !distinct_view_columns.is_empty() {
            self.distinct_view_columns = distinct_view_columns;
        }
        self
    }

    /// Sets the count1 record-counter partial column of a retracting two-phase merge (-1 = count
    /// rows ±1). A builder for the same reason as {@link with_filter_columns}.
    pub(crate) fn with_record_count_column(mut self, record_count_column: i64) -> Self {
        self.record_count_column = record_count_column;
        self
    }

    /// Sets the idle-state retention (`table.exec.state.ttl`) in millis; 0 (Flink's default)
    /// disables expiry. A builder for the same reason as {@link with_filter_columns}.
    pub(crate) fn with_ttl_emission(mut self, emit_unchanged: bool) -> Self {
        self.ttl_emit_unchanged = emit_unchanged;
        self
    }

    pub(crate) fn with_state_ttl(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = ttl_ms.max(0);
        self
    }

    /// Reclaims every group whose TTL elapsed with no further touch — the lazy per-touch expiry
    /// never sees such a key again. Silent, like Flink's background cleanup.
    fn sweep_expired(&mut self, ttl: StateTtl) {
        let track = self.memory.tracking();
        let mut reclaimed = 0isize;
        let preserve_views = self.stock_extrema;
        let kinds = &self.kinds;
        let types = &self.accumulator_types;
        self.store.retain_live(&mut |key, state| {
            if state.accumulator_present && ttl.expired(state.last_write_ms) {
                let before = if track {
                    group_key_state_bytes(state)
                } else {
                    0
                };
                let retained = preserve_views && state.expire_stock_accumulator(kinds, types);
                if track {
                    reclaimed += if retained {
                        (before - group_key_state_bytes(state)) as isize
                    } else {
                        (before + byte_key_bytes(key)) as isize
                    };
                }
                retained
            } else {
                true
            }
        });
        if reclaimed != 0 {
            self.memory.record(-reclaimed);
        }
    }

    /// Inserts a key's empty state on its first touch and returns it for folding.
    fn create(&mut self, key: ByteKey) -> &mut GroupKeyState {
        let state = GroupKeyState {
            accumulator_present: true,
            aggs: self
                .kinds
                .iter()
                .zip(&self.accumulator_types)
                .map(|(&kind, vt)| GroupAggState::new(kind, vt))
                .collect(),
            records: 0,
            last_output: None,
            last_output_bytes: 0,
            last_write_ms: 0,
            distinct_retention: None,
        };
        self.store.insert(key, state)
    }

    /// Folds the batch's rows into per-key state in input order, honoring each row's `RowKind`, and
    /// returns the changelog rows produced, in emission order. `now_ms` is the host's wall-clock
    /// reading for this call (only read when state TTL is on).
    fn bind_ordered_value_type(&mut self, index: usize, data_type: &DataType) {
        if self.value_types[index] == DataType::Null
            && matches!(
                self.kinds[index],
                group_aggregate_kind::FIRST_VALUE_APPEND
                    | group_aggregate_kind::LAST_VALUE_APPEND
                    | group_aggregate_kind::FIRST_VALUE_RETRACT
                    | group_aggregate_kind::LAST_VALUE_RETRACT
                    | group_aggregate_kind::FIRST_VALUE_DISTINCT
                    | group_aggregate_kind::LAST_VALUE_DISTINCT
            )
        {
            self.value_types[index] = data_type.clone();
            self.accumulator_types[index] = data_type.clone();
            self.result_types[index] = data_type.clone();
            self.state_types[index] = data_type.clone();
        }
    }

    pub(crate) fn update(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let canonical = string_input::canonical(batch)?;
        let batch = canonical.as_ref();
        if self.stock_append_only == Some(true)
            && row_kind_column(batch).is_some_and(|kinds| {
                kinds.null_count() != 0 || kinds.iter().flatten().any(|kind| !matches!(kind, 0 | 2))
            })
        {
            return Err(DataFusionError::Execution(
                "append-only grouped state does not support retractions".into(),
            ));
        }
        for i in 0..self.kinds.len() {
            if self.value_columns[i] >= 0 {
                self.bind_ordered_value_type(
                    i,
                    batch.column(self.value_columns[i] as usize).data_type(),
                );
            }
        }
        self.snapshot_cache = None;
        self.last_input_ms = now_ms;
        if self.mini_batch
            && (self.ttl_ms > 0 || self.stock_retracting_bundle())
            && !self.draining_deferred
        {
            return self.update_regular(batch, now_ms);
        }
        if let Some(output) = self.try_update_single_append(batch, now_ms)? {
            return Ok(output);
        }
        self.update_regular(batch, now_ms)
    }

    fn update_regular(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let stock_append_only = self.stock_append_only == Some(true);
        let stock_global_merge = self.stock_global_merge;
        let stock_distinct_counters = self.stock_distinct_counters;
        let stock_extrema_inputs: Vec<_> = self
            .kinds
            .iter()
            .enumerate()
            .map(|(i, kind)| {
                (self.stock_extrema
                    && matches!(
                        *kind,
                        group_aggregate_kind::MIN_MAPPED_PARTIAL
                            | group_aggregate_kind::MAX_MAPPED_PARTIAL
                    ))
                .then(|| batch.column(self.value_columns[i] as usize))
            })
            .collect();
        self.snapshot_cache = None;
        self.last_input_ms = now_ms;
        if self.mini_batch
            && (self.ttl_ms > 0 || self.stock_retracting_bundle())
            && !self.draining_deferred
        {
            // The host reads retained global state only when its temporary bundle is merged.
            let mut added = batch.get_array_memory_size() + std::mem::size_of::<RecordBatch>();
            let mut encoder = BinaryRowBatchEncoder::new(
                batch,
                &self.key_columns,
                &self.key_timestamp_precisions,
            );
            for row in 0..batch.num_rows() {
                let key = encoder.encode(row);
                if !self.deferred_keys.contains_key(key) {
                    added += byte_key_bytes(key);
                    self.deferred_keys.insert(ByteKey::from(key), ());
                }
            }
            self.deferred_bytes += added;
            self.deferred_batches.push((batch.clone(), added));
            if self.memory.tracking() {
                self.memory.record(added as isize);
            }
            self.memory.account()?;
            return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
        }
        let ttl = StateTtl::new(self.ttl_ms, now_ms);
        // The sweep reclaims groups no later row ever touches. Once per TTL period bounds its
        // amortized cost at one map walk per period; it must not run mid-bundle, where removing a
        // staged key's state would turn silent expiry into a spurious -D at the flush.
        if ttl.enabled()
            && self.staged_changes.is_empty()
            && now_ms >= self.last_sweep_ms + self.ttl_ms
        {
            self.sweep_expired(ttl);
            self.last_sweep_ms = now_ms;
        }
        // A read-through backend hydrates every key this batch can touch in one probe; point
        // accesses in the per-row loop below are then guaranteed resident (memory: no-op).
        self.store
            .begin_batch(batch, &self.key_columns, &self.key_timestamp_precisions)?;
        let n = batch.num_rows();
        let num_agg = self.kinds.len();
        let view_groups: Vec<_> = self
            .distinct_view_columns
            .iter()
            .map(|&column| {
                (column >= 0)
                    .then(|| {
                        batch
                            .schema()
                            .field(column as usize)
                            .metadata()
                            .get(DISTINCT_VIEW_SOURCE)
                            .cloned()
                    })
                    .flatten()
            })
            .collect();
        let same_view = |a: usize, b: usize| {
            self.distinct_view_columns[a] == self.distinct_view_columns[b]
                || view_groups[a]
                    .as_ref()
                    .is_some_and(|group| view_groups[b].as_ref() == Some(group))
        };
        let ordered_views: Vec<Option<DataType>> = self
            .kinds
            .iter()
            .enumerate()
            .map(|(i, kind)| {
                (matches!(
                    *kind,
                    group_aggregate_kind::COUNT_DISTINCT
                        | group_aggregate_kind::SUM_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT
                        | group_aggregate_kind::LISTAGG_DISTINCT_APPEND
                        | group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
                        | group_aggregate_kind::SUM_ZERO_DISTINCT
                ) && self.distinct_view_columns[i] >= 0
                    && (ordered_distinct_type(&self.value_types[i])
                        || self.value_types[i] == DataType::Utf8)
                    && (self.stock_global_merge && ordered_distinct_type(&self.value_types[i])
                        || (0..num_agg).any(|j| {
                            matches!(
                                self.kinds[j],
                                group_aggregate_kind::SUM_DISTINCT
                                    | group_aggregate_kind::AVG_DISTINCT
                                    | group_aggregate_kind::LISTAGG_DISTINCT_APPEND
                                    | group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
                                    | group_aggregate_kind::SUM_ZERO_DISTINCT
                            ) && self.distinct_view_columns[j] >= 0
                                && self.value_types[j] == self.value_types[i]
                                && same_view(i, j)
                        })))
                .then(|| self.value_types[i].clone())
            })
            .collect();
        let ordered_sources: Vec<_> = ordered_views
            .iter()
            .enumerate()
            .map(|(i, metadata)| {
                metadata.as_ref().map(|data_type| {
                    (0..i)
                        .find(|&previous| {
                            ordered_views[previous].as_ref() == Some(data_type)
                                && same_view(previous, i)
                        })
                        .unwrap_or(i)
                })
            })
            .collect();
        assert!(
            self.mini_batch || ordered_views.iter().all(Option::is_none),
            "ordered numeric DISTINCT merge requires a logical mini-batch"
        );
        // `None` is a COUNT(*) aggregate (no argument column): it counts every row. A present column
        // counts/folds only non-null rows, matching the host's COUNT(col)/SUM null handling.
        let value_columns: Vec<Option<ValueColumn>> = (0..num_agg)
            .map(|i| {
                if self.value_columns[i] < 0 {
                    return None;
                }
                let column = batch.column(self.value_columns[i] as usize);
                // Build from the column's actual type: the numeric folds read a typed value, while a
                // non-numeric column (only COUNT admits one) is read for null-ness alone.
                Some(match column.data_type() {
                    DataType::Int64 => {
                        ValueColumn::I64(column.as_any().downcast_ref().expect("int64 value"))
                    }
                    DataType::Int32 => {
                        ValueColumn::I32(column.as_any().downcast_ref().expect("int32 value"))
                    }
                    DataType::Int16 => {
                        ValueColumn::I16(column.as_any().downcast_ref().expect("int16 value"))
                    }
                    DataType::Int8 => {
                        ValueColumn::I8(column.as_any().downcast_ref().expect("int8 value"))
                    }
                    DataType::Float64 => {
                        ValueColumn::F64(column.as_any().downcast_ref().expect("float64 value"))
                    }
                    DataType::Float32 => {
                        ValueColumn::F32(column.as_any().downcast_ref().expect("float32 value"))
                    }
                    DataType::Decimal128(_, _) => ValueColumn::Decimal128(
                        column.as_any().downcast_ref().expect("decimal128 value"),
                    ),
                    _ => ValueColumn::NullOnly(column),
                })
            })
            .collect();
        let percentiles = self.kinds.iter().any(|&kind| is_percentile(kind)).then(|| {
            self.kinds
                .iter()
                .enumerate()
                .map(|(i, &kind)| {
                    is_percentile(kind).then(|| percentile::Arguments {
                        value_type: batch.column(self.value_columns[i] as usize).data_type(),
                        fractions: batch.column(self.count_columns[i] as usize),
                        frequency: self
                            .count_columns
                            .get(num_agg + i)
                            .filter(|&&column| column >= 0)
                            .map(|&column| batch.column(column as usize)),
                    })
                })
                .collect::<Vec<_>>()
        });
        // Keys are encoded on the fly into the encoder's reused buffer: state probes borrow the
        // bytes, and a key is copied into an owned `ByteKey` only when it first enters the map.
        let mut key_encoder =
            BinaryRowBatchEncoder::new(batch, &self.key_columns, &self.key_timestamp_precisions);
        let row_kinds = row_kind_column(batch);
        // Per aggregate, a two-phase distinct-view column: the local bundle's (value, count)
        // entries as a list of structs, merged with multiplicities instead of per-row values.
        let view_cols: Vec<Option<(&arrow::array::ListArray, &ArrayRef, &Int64Array)>> = (0
            ..num_agg)
            .map(|i| {
                (self.distinct_view_columns[i] >= 0).then(|| {
                    let list =
                        group_partial_map(batch.column(self.distinct_view_columns[i] as usize));
                    let entries = list
                        .values()
                        .as_any()
                        .downcast_ref::<arrow::array::StructArray>()
                        .expect("distinct view entries must be structs");
                    let counts = entries
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("distinct view counts must be bigint");
                    (list, entries.column(0), counts)
                })
            })
            .collect();
        let view_values: Vec<_> = view_cols
            .iter()
            .map(|view| view.map(|(_, values, _)| DistinctColumn::new(values)))
            .collect();
        // Per aggregate, the value column index for a COUNT(DISTINCT) (kind 7) or SUM(DISTINCT)
        // (kind 9), else None — the single-phase per-row fold; view-merged aggregates take the
        // list path above instead. Captured before the per-row loop so the loop body reads no
        // `self` field while `state` is borrowed.
        let distinct_cols: Vec<Option<usize>> = (0..num_agg)
            .map(|i| {
                (matches!(
                    self.kinds[i],
                    group_aggregate_kind::COUNT_DISTINCT
                        | group_aggregate_kind::SUM_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                        | group_aggregate_kind::SUM_ZERO_DISTINCT
                ) && self.distinct_view_columns[i] < group_aggregate_kind::SUM)
                    .then_some(self.value_columns[i] as usize)
            })
            .collect();
        // Downcast fixed-width DISTINCT inputs once per batch.
        let distinct_columns: Vec<_> = distinct_cols
            .iter()
            .map(|c| c.map(|c| DistinctColumn::new(batch.column(c))))
            .collect();
        let collection_columns: Vec<_> = (0..num_agg)
            .map(|i| {
                is_collection(self.kinds[i]).then(|| {
                    collection_agg::CollectionColumn::new(
                        batch.column(self.value_columns[i] as usize),
                    )
                })
            })
            .collect();
        let ordered_columns: Vec<Option<ordered_value::OrderedValueColumn>> = self
            .kinds
            .iter()
            .zip(&self.value_columns)
            .map(|(&kind, &column)| {
                is_ordered_value(kind)
                    .then(|| ordered_value::OrderedValueColumn::new(batch.column(column as usize)))
            })
            .collect();
        // Per aggregate, a nonnumeric MIN/MAX value column — folded as a scalar into
        // typed running state for insert-only inputs, or the Extremes multiset otherwise.
        let scalar_extreme_cols: Vec<Option<usize>> = (0..num_agg)
            .map(|i| {
                if matches!(
                    self.kinds[i],
                    group_aggregate_kind::MIN
                        | group_aggregate_kind::MAX
                        | group_aggregate_kind::MIN_APPEND
                        | group_aggregate_kind::MAX_APPEND
                ) && self.value_columns[i] >= 0
                    && self.distinct_view_columns[i] < 0
                {
                    let col = self.value_columns[i] as usize;
                    let data_type = batch.column(col).data_type();
                    (matches!(
                        data_type,
                        DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Utf8View
                            | DataType::Date32
                            | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                            | DataType::Boolean
                    ) || streamfusion_bridge::timestamp::is_timestamp(data_type))
                    .then_some(col)
                } else {
                    None
                }
            })
            .collect();
        let java_string_columns: Vec<_> = scalar_extreme_cols
            .iter()
            .map(|column| {
                column
                    .and_then(|column| {
                        streamfusion_bridge::string_cache::string_cache_column(batch, column)
                    })
                    .map(streamfusion_bridge::string_cache::JavaStringCacheColumn::new)
            })
            .collect();
        let string_slots: Vec<_> = self
            .kinds
            .iter()
            .zip(&self.result_types)
            .enumerate()
            .filter_map(|(slot, (kind, ty))| {
                (matches!(
                    *kind,
                    group_aggregate_kind::MIN_APPEND | group_aggregate_kind::MAX_APPEND
                ) && *ty == DataType::Utf8)
                    .then_some(slot)
            })
            .collect();
        let mut string_outputs: Vec<Vec<Option<Arc<[u16]>>>> =
            string_slots.iter().map(|_| Vec::new()).collect();
        let list_columns: Vec<_> = (0..num_agg)
            .map(|i| {
                (is_list_agg(self.kinds[i])
                    && !list_agg::is_merge(self.kinds[i])
                    && self.distinct_view_columns[i] < 0)
                    .then(|| {
                        (
                            StringColumn::new(batch.column(self.value_columns[i] as usize)),
                            (self.count_columns[i] >= 0).then(|| {
                                StringColumn::new(batch.column(self.count_columns[i] as usize))
                            }),
                        )
                    })
            })
            .collect();
        let list_partials: Vec<_> = (0..num_agg)
            .map(|i| {
                list_agg::is_merge(self.kinds[i]).then(|| {
                    batch
                        .column(self.value_columns[i] as usize)
                        .as_any()
                        .downcast_ref::<arrow::array::StructArray>()
                        .expect("LISTAGG structured partial")
                })
            })
            .collect();
        let json_columns: Vec<_> = (0..num_agg)
            .map(|i| {
                (is_json_agg(self.kinds[i]) && !json_agg::is_object_merge(self.kinds[i])).then(
                    || {
                        (
                            StringColumn::new(batch.column(self.value_columns[i] as usize)),
                            (self.count_columns[i] >= 0).then(|| {
                                StringColumn::new(batch.column(self.count_columns[i] as usize))
                            }),
                        )
                    },
                )
            })
            .collect();
        let json_partials: Vec<_> = (0..num_agg)
            .map(|i| {
                json_agg::is_object_merge(self.kinds[i]).then(|| {
                    batch
                        .column(self.value_columns[i] as usize)
                        .as_any()
                        .downcast_ref::<arrow::array::ListArray>()
                        .expect("JSON object partial")
                })
            })
            .collect();
        // Per aggregate, the two-phase AVG count-partial column (None = not a merge): the value
        // column is the pre-summed sum partial and the count folds from this column, not +1 per row.
        let single_count_cols: Vec<Option<&Int32Array>> = (0..num_agg)
            .map(|i| {
                (self.count_columns[i] >= 0 && self.kinds[i] == group_aggregate_kind::SINGLE_VALUE)
                    .then(|| {
                        batch
                            .column(self.count_columns[i] as usize)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .expect("single-value count partial must be int")
                    })
            })
            .collect();
        let merge_count_cols: Vec<Option<&Int64Array>> = (0..num_agg)
            .map(|i| {
                (self.count_columns[i] >= 0
                    && self.kinds[i] != group_aggregate_kind::SINGLE_VALUE
                    && !is_list_agg(self.kinds[i])
                    && !is_json_agg(self.kinds[i])
                    && !is_percentile(self.kinds[i]))
                .then(|| {
                    batch
                        .column(self.count_columns[i] as usize)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("avg count partial column must be bigint")
                })
            })
            .collect();
        // Per aggregate, the FILTER boolean column (None = unfiltered). A row folds into aggregate i
        // only where this is TRUE — a NULL or FALSE skips it, matching SQL FILTER / Flink's filterArg.
        let filter_cols: Vec<Option<&BooleanArray>> = (0..num_agg)
            .map(|i| {
                (self.filter_columns[i] >= 0).then(|| {
                    batch
                        .column(self.filter_columns[i] as usize)
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .expect("filter column must be boolean")
                })
            })
            .collect();
        // A retracting two-phase merge: each row's contribution to the key's record count is the
        // count1 partial (the local's netted ±rows), not ±1.
        let record_counts: Option<&Int64Array> = (self.record_count_column >= 0).then(|| {
            batch
                .column(self.record_count_column as usize)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("record count partial column must be bigint")
        });

        // Immediate DISTINCT ordered aggregates can reuse the cached tuple one cell at a time.
        let mut retained_groups: Vec<(usize, Vec<usize>)> = Vec::new();
        if ttl.enabled() {
            for i in 0..num_agg {
                if self.distinct_modes[i].is_none() || ordered_views[i].is_some() {
                    continue;
                }
                if let Some((_, targets)) = retained_groups.iter_mut().find(|(source, _)| {
                    if self.distinct_view_columns[i] >= 0 {
                        self.distinct_view_columns[*source] >= 0 && same_view(*source, i)
                    } else {
                        self.distinct_view_columns[*source] < 0
                            && self.distinct_arguments(*source) == self.distinct_arguments(i)
                    }
                }) {
                    targets.push(i);
                } else {
                    retained_groups.push((i, vec![i]));
                }
            }
        }
        let mut retained_touches = Vec::with_capacity(retained_groups.len());
        let global_retained_groups: Vec<_> = ordered_sources
            .iter()
            .enumerate()
            .filter(|(i, source)| {
                ttl.enabled() && **source == Some(*i) && self.distinct_modes[*i].is_some()
            })
            .map(|(source, _)| {
                let targets: Vec<_> = ordered_sources
                    .iter()
                    .enumerate()
                    .filter_map(|(target, other)| (*other == Some(source)).then_some(target))
                    .collect();
                (source, targets)
            })
            .chain(
                retained_groups
                    .iter()
                    .filter(|(source, _)| self.distinct_view_columns[*source] >= 0)
                    .cloned(),
            )
            .collect();
        let retained_inputs = self.value_columns.clone();
        let retained_timestamps: Vec<_> = retained_inputs
            .iter()
            .map(|&column| {
                (column >= 0
                    && streamfusion_bridge::timestamp::is_component_timestamp(
                        batch.column(column as usize).data_type(),
                    ))
                .then(|| {
                    streamfusion_bridge::timestamp::TimestampColumn::try_new(
                        batch.column(column as usize).as_ref(),
                    )
                    .expect("retained timestamp column")
                })
            })
            .collect();
        let retained_modes = self.distinct_modes.clone();
        let preserved_states = self.preserve_distinct_state.clone();
        let distinct_ordered = !self.mini_batch
            && self.kinds.iter().any(|kind| {
                matches!(
                    *kind,
                    group_aggregate_kind::FIRST_VALUE_DISTINCT
                        | group_aggregate_kind::LAST_VALUE_DISTINCT
                )
            })
            && self.kinds.iter().enumerate().all(|(i, kind)| {
                matches!(
                    *kind,
                    group_aggregate_kind::FIRST_VALUE_DISTINCT
                        | group_aggregate_kind::LAST_VALUE_DISTINCT
                        | group_aggregate_kind::COUNT_DISTINCT
                ) || *kind == group_aggregate_kind::COUNT
                    && self.value_columns[i] < 0
                    && self.count_columns[i] < 0
            })
            && self.distinct_view_columns.iter().all(|column| *column < 0);
        let mut result_changed = vec![false; num_agg];
        let mut replacements = vec![None; num_agg];
        // Output keys are gathered from the input row that caused each transition.
        let mut output = GroupChanges {
            rows: Vec::new(),
            results: self
                .result_types
                .iter()
                .map(|ty| {
                    if distinct_ordered {
                        ScalarValues::new(ty)
                    } else {
                        ScalarValues::Scalar(Vec::new(), ty.clone())
                    }
                })
                .collect(),
            kinds: Vec::new(),
        };

        let track = self.memory.tracking();
        // One unfiltered SINGLE_VALUE accumulator already holds the complete result.
        let single_value = self.kinds.as_slice() == [14] && self.filter_columns[0] < 0;
        let zero_sum_merges: Vec<bool> = self
            .kinds
            .iter()
            .map(|&kind| kind == group_aggregate_kind::SUM_ZERO_MERGE)
            .collect();
        let sum_merges: Vec<_> = (0..num_agg)
            .map(|i| {
                self.mini_batch
                    && self.count_columns[i] >= 0
                    && matches!(
                        self.kinds[i],
                        group_aggregate_kind::SUM
                            | group_aggregate_kind::AVG
                            | RETRACTING_DECIMAL_SUM
                    )
            })
            .collect();
        let staged_key_batch = self.staged_key_batches.len();
        let mut retained_key_batch = false;
        let mut staged_delta = 0usize;
        let mut mapped_delta = 0isize;
        for row in 0..n {
            let key = key_encoder.encode(row);
            // RowKind: 0 +I, 1 -U, 2 +U, 3 -D (absent column ⇒ INSERT). UB/delete retract; I/UA add.
            let kind = row_kinds.map_or(0, |kinds| kinds.value(row));
            let retract = kind == 1 || kind == 3;
            // An expired group is deleted on read and treated as never seen (Flink's
            // NeverReturnExpired): the next add re-enters through the fresh +I path below, and a
            // retraction falls into the no-accumulator skip. Nothing is emitted for the expiry.
            let mut expired_bytes = 0isize;
            let exists = if ttl.enabled() {
                match self.store.get(key) {
                    Some(state)
                        if state.accumulator_present && ttl.expired(state.last_write_ms) =>
                    {
                        let before = group_key_state_bytes(state);
                        let retained = self.stock_extrema
                            && self
                                .store
                                .get_mut(key)
                                .unwrap()
                                .expire_stock_accumulator(&self.kinds, &self.accumulator_types);
                        expired_bytes = if retained {
                            (before - group_key_state_bytes(self.store.get(key).unwrap())) as isize
                        } else {
                            self.store.remove(key);
                            (before + byte_key_bytes(key)) as isize
                        };
                        false
                    }
                    present => present.is_some_and(|state| state.accumulator_present),
                }
            } else {
                self.store
                    .get(key)
                    .is_some_and(|state| state.accumulator_present)
            };
            if track && expired_bytes != 0 {
                self.memory.record(-expired_bytes);
            }
            let resident = self.store.contains(key);
            let first_bundle_touch = self.mini_batch && !self.staged_changes.contains_key(key);
            let output_start = output.rows.len();
            let before = if track && resident {
                group_key_state_bytes(self.store.get(key).expect("key present")) as isize
            } else {
                0
            };
            if self.store.serializes_values()
                && !string_slots.is_empty()
                && (!self.mini_batch || first_bundle_touch)
            {
                if let Some(state) = self.store.get_mut(key) {
                    // Stock RocksDB deserializes accState for each record, including records
                    // within one Arrow batch. Its previous value has no Java string cache.
                    for &slot in &string_slots {
                        state.aggs[slot].clear_string_cache();
                    }
                }
            }
            let previous_string_caches = group_string_caches(self.store.get(key), &string_slots);
            if !exists && retract {
                continue; // no accumulator for a key's first message being a retraction (host skips it)
            }
            // Immediate mode needs the preceding tuple for every input row. Mini-batch mode moves
            // it out only on the key's first touch and retains an Arrow row reference for the key;
            // intermediate rows then mutate state without materializing aggregate output.
            if exists && ttl.enabled() {
                let state = self.store.get_mut(key).expect("key present");
                if first_bundle_touch {
                    for (source, targets) in &global_retained_groups {
                        state
                            .distinct_retention
                            .get_or_insert_with(Default::default)
                            .seed_shared(*source, targets, &state.aggs, state.last_write_ms);
                    }
                }
                let mut expired_view = false;
                for agg in &mut state.aggs {
                    match agg {
                        GroupAggState::Collection(collection) => {
                            expired_view |= collection.expire(ttl);
                        }
                        GroupAggState::Json(json) => {
                            expired_view |= json.expire(ttl, state.last_write_ms)
                        }
                        GroupAggState::List(list) => {
                            expired_view |= list.expire(ttl, state.last_write_ms)
                        }
                        _ => {}
                    }
                }
                if expired_view {
                    state.last_output = None;
                    state.last_output_bytes = 0;
                }
            }
            let mut prev = if exists && (!self.mini_batch || first_bundle_touch) {
                let state = self.store.get_mut(key).expect("key present");
                if stock_append_only {
                    state.retain_append_presence();
                }
                match state.last_output.take() {
                    Some(cached) => {
                        state.last_output_bytes = 0;
                        Some(cached)
                    }
                    // Restored state or immediate, unfiltered SINGLE_VALUE has no cache.
                    None => Some(output_of(state, &self.result_types)?),
                }
            } else {
                None
            };
            if first_bundle_touch {
                if !retained_key_batch {
                    staged_delta += batch.get_array_memory_size();
                    self.staged_key_batches.push(batch.clone());
                    retained_key_batch = true;
                }
                let owned = ByteKey::from(key);
                self.staged_order.push(owned.clone());
                staged_delta += staged_group_change_bytes(&owned, &prev, &previous_string_caches);
                self.staged_changes.insert(
                    owned,
                    StagedGroupChange {
                        old: prev.take(),
                        string_caches: previous_string_caches.clone(),
                        key_batch: staged_key_batch,
                        key_row: row,
                    },
                );
            }
            for (i, partial) in list_partials.iter().enumerate() {
                let Some(partial) = partial else {
                    continue;
                };
                let incoming = ListAggState::from_partial(partial, row);
                if !self.list_partials.contains_key(key) {
                    staged_delta +=
                        byte_key_bytes(key) + num_agg * std::mem::size_of::<Option<ListAggState>>();
                    self.list_partials
                        .insert(ByteKey::from(key), (0..num_agg).map(|_| None).collect());
                }
                let slot = &mut self.list_partials.get_mut(key).unwrap()[i];
                let before = slot.as_ref().map_or(0, |state| {
                    state.bytes() - std::mem::size_of::<ListAggState>()
                });
                if let Some(buffer) = slot {
                    buffer.merge(
                        incoming,
                        self.kinds[i] == group_aggregate_kind::LISTAGG_MERGE_WITH_SEPARATOR,
                        StateTtl::new(0, now_ms),
                    );
                } else {
                    let mut buffer = ListAggState::new(25);
                    buffer.merge(
                        incoming,
                        self.kinds[i] == group_aggregate_kind::LISTAGG_MERGE_WITH_SEPARATOR,
                        StateTtl::new(0, now_ms),
                    );
                    *slot = Some(buffer);
                }
                mapped_delta += (slot.as_ref().unwrap().bytes()
                    - std::mem::size_of::<ListAggState>()) as isize
                    - before as isize;
            }
            for i in 0..num_agg {
                if !matches!(
                    self.kinds[i],
                    group_aggregate_kind::MIN_MAPPED_PARTIAL
                        | group_aggregate_kind::MAX_MAPPED_PARTIAL
                ) || self.distinct_view_columns[i] < group_aggregate_kind::SUM
                {
                    continue;
                }
                let incoming = MappedExtreme::from_partial(
                    batch.column(self.distinct_view_columns[i] as usize),
                    row,
                    self.kinds[i] == group_aggregate_kind::MIN_MAPPED_PARTIAL,
                );
                if !self.extreme_partials.contains_key(key) {
                    staged_delta += byte_key_bytes(key)
                        + num_agg * std::mem::size_of::<Option<MappedExtreme>>();
                    self.extreme_partials
                        .insert(ByteKey::from(key), (0..num_agg).map(|_| None).collect());
                }
                let slot = &mut self.extreme_partials.get_mut(key).unwrap()[i];
                let before = slot.as_ref().map_or(0, |state| {
                    state.bytes() - std::mem::size_of::<MappedExtreme>()
                });
                if let Some(buffer) = slot {
                    buffer.merge(&incoming, StateTtl::new(0, now_ms), 0);
                } else {
                    *slot = Some(incoming);
                }
                mapped_delta += (slot.as_ref().unwrap().bytes()
                    - std::mem::size_of::<MappedExtreme>())
                    as isize
                    - before as isize;
            }
            for (i, metadata) in ordered_views.iter().enumerate() {
                if ordered_sources[i] != Some(i) {
                    continue;
                }
                let Some(data_type) = metadata else {
                    continue;
                };
                let (list, values, _) = view_cols[i].expect("ordered numeric membership view");
                if !self.numeric_views.contains_key(key) {
                    let owned = ByteKey::from(key);
                    let buffers = (0..num_agg).map(|_| None).collect::<Vec<_>>();
                    staged_delta += byte_key_bytes(key) + numeric_buffers_bytes(&buffers);
                    self.numeric_views.insert(owned, buffers);
                }
                let buffers = self.numeric_views.get_mut(key).unwrap();
                let before = buffers[i].as_ref().map_or(0, |buffer| {
                    buffer.bytes() - std::mem::size_of::<NumericViewBuffer>()
                });
                let buffer = buffers[i].get_or_insert_with(|| NumericViewBuffer::new(data_type));
                if data_type == &DataType::Utf8 && buffer.separator.is_none() {
                    let separator = batch
                        .schema_ref()
                        .field(self.distinct_view_columns[i] as usize)
                        .metadata()
                        .get(DISTINCT_VIEW_SEPARATOR);
                    buffer
                        .order
                        .set_string_separator(separator.map(String::as_str));
                    buffer.separator = Some(separator.map_or(",", String::as_str).to_owned());
                }
                for entry in
                    list.value_offsets()[row] as usize..list.value_offsets()[row + 1] as usize
                {
                    let relative = entry - list.value_offsets()[row] as usize;
                    let mut deltas = Vec::new();
                    for target in 0..num_agg {
                        if ordered_sources[target] != Some(i) {
                            continue;
                        }
                        let (other_list, _, other_counts) =
                            view_cols[target].expect("shared numeric view");
                        assert_eq!(
                            other_list.value_offsets()[row + 1] - other_list.value_offsets()[row],
                            list.value_offsets()[row + 1] - list.value_offsets()[row],
                            "shared view entry alignment"
                        );
                        let entry = other_list.value_offsets()[row] as usize + relative;
                        if self.stock_global_merge && other_counts.is_null(entry) {
                            return Err(DataFusionError::Execution(
                                "NULL append DISTINCT membership".into(),
                            ));
                        }
                        deltas.push((target, other_counts.value(entry)));
                    }
                    let value = ScalarValue::try_from_array(values, entry)?;
                    if self.stock_global_merge {
                        buffer.merge_stock_entry(&value, &deltas)?;
                    } else {
                        buffer.merge_entry(&value, &deltas);
                    }
                }
                mapped_delta += (buffer.bytes() - std::mem::size_of::<NumericViewBuffer>())
                    as isize
                    - before as isize;
            }
            for i in 0..num_agg {
                if self.stock_global_merge
                    || !sum_merges[i]
                    || filter_cols[i]
                        .is_some_and(|filter| filter.is_null(row) || !filter.value(row))
                {
                    continue;
                }
                assert!(!retract, "global sum partials are insert-only");
                if !self.sum_partials.contains_key(key) {
                    let buffers = (0..num_agg).map(|_| None).collect::<Vec<_>>();
                    staged_delta += byte_key_bytes(key)
                        + buffers.len() * std::mem::size_of::<Option<RunningAgg>>();
                    self.sum_partials.insert(ByteKey::from(key), buffers);
                }
                let buffer = self.sum_partials.get_mut(key).unwrap()[i].get_or_insert_with(|| {
                    RunningAgg::new(
                        if self.kinds[i] == group_aggregate_kind::AVG {
                            8
                        } else {
                            self.kinds[i]
                        },
                        batch.column(self.value_columns[i] as usize).data_type(),
                    )
                });
                match value_columns[i]
                    .as_ref()
                    .expect("sum partial column")
                    .at(row)
                {
                    Some(value) => buffer.fold(value),
                    None => {
                        if let RunningAgg::AvgPartialSumDecimal { overflow, .. } = buffer {
                            *overflow = true;
                        }
                    }
                }
            }
            result_changed.fill(false);
            if self.stock_global_merge {
                self.stage_stock_partial(key, batch, row)?;
            }
            let group_alive = {
                let state = if resident {
                    self.store.get_mut(key).expect("key present")
                } else {
                    self.create(ByteKey::from(key))
                };
                state.accumulator_present = true;
                retained_touches.clear();
                if !ttl.enabled() {
                    state.distinct_retention = None;
                }
                for &(source, ref targets) in &retained_groups {
                    if view_cols[source].is_some() {
                        let mut incoming: HashMap<ordered_retention::ValueKey, Vec<(usize, i64)>> =
                            HashMap::default();
                        for &target in targets {
                            let (list, values, counts) =
                                view_cols[target].expect("retained global distinct view");
                            for entry in list.value_offsets()[row] as usize
                                ..list.value_offsets()[row + 1] as usize
                            {
                                let value = match view_values[target].as_ref().unwrap() {
                                    DistinctColumn::Timestamp(column) => ScalarValue::Decimal128(
                                        (!column.is_null(entry))
                                            .then(|| column.value(entry).unwrap().nanos()),
                                        38,
                                        0,
                                    ),
                                    _ => ordered_value::compact_value(ScalarValue::try_from_array(
                                        values, entry,
                                    )?),
                                };
                                if !value.is_null() {
                                    incoming
                                        .entry(ordered_retention::ValueKey(value))
                                        .or_default()
                                        .push((target, counts.value(entry)));
                                }
                            }
                        }
                        for (value, deltas) in incoming {
                            state
                                .distinct_retention
                                .get_or_insert_with(Default::default)
                                .prepare_global(
                                    source,
                                    &value,
                                    targets,
                                    &mut state.aggs,
                                    ttl,
                                    state.last_write_ms,
                                );
                            let write = !retained_modes[source].unwrap()
                                || deltas.iter().any(|&(target, delta)| {
                                    let old = state.aggs[target].distinct_count(&value.0);
                                    old <= 0 && old.wrapping_add(delta) > 0
                                });
                            retained_touches.push((source, value, Some(write)));
                        }
                        continue;
                    }
                    if !targets.iter().any(|&i| {
                        filter_cols[i]
                            .is_none_or(|filter| !filter.is_null(row) && filter.value(row))
                    }) {
                        continue;
                    }
                    let value = if let Some(column) = &retained_timestamps[source] {
                        ScalarValue::Decimal128(
                            (!column.is_null(row)).then(|| {
                                column.value(row).expect("retained timestamp value").nanos()
                            }),
                            38,
                            0,
                        )
                    } else {
                        ScalarValue::try_from_array(
                            batch.column(retained_inputs[source] as usize),
                            row,
                        )?
                    };
                    if value.is_null() && !targets.iter().any(|&i| matches!(&state.aggs[i], GroupAggState::Collection(collection) if collection.accepts_null())) {
                        continue;
                    }
                    let value = ordered_retention::ValueKey(value);
                    state
                        .distinct_retention
                        .get_or_insert_with(Default::default)
                        .prepare(source, &value, targets, &mut state.aggs, ttl);
                    retained_touches.push((source, value, None));
                }
                for i in 0..num_agg {
                    if stock_global_merge {
                        continue;
                    }
                    // FILTER: fold into this aggregate only where its filter is TRUE (NULL/FALSE skip).
                    if let Some(filter) = filter_cols[i] {
                        if filter.is_null(row) || !filter.value(row) {
                            continue;
                        }
                    }
                    result_changed[i] = true;
                    if let GroupAggState::Mapped(mapped) = &mut state.aggs[i] {
                        if let Some(input) = stock_extrema_inputs[i] {
                            mapped.update_at(
                                ScalarValue::try_from_array(input, row)?,
                                retract,
                                ttl,
                                state.last_write_ms,
                            );
                        }
                        continue;
                    }
                    if let GroupAggState::Percentile(state) = &mut state.aggs[i] {
                        let arguments = percentiles
                            .as_ref()
                            .and_then(|slots| slots[i].as_ref())
                            .expect("PERCENTILE argument columns");
                        if state.needs_percentages(retract) {
                            state.set_percentages(arguments.percentages(row)?)?;
                        }
                        let value = value_columns[i]
                            .as_ref()
                            .and_then(|column| column.at(row))
                            .map(|value| percentile::to_double(value, arguments.value_type));
                        result_changed[i] = state.update(value, arguments.frequency(row), retract);
                        continue;
                    }
                    if let GroupAggState::Collection(collection) = &mut state.aggs[i] {
                        result_changed[i] = collection.update(
                            collection_columns[i].as_ref().unwrap(),
                            row,
                            retract,
                            ttl,
                            retained_modes[i] == Some(true),
                        );
                        continue;
                    }
                    if let GroupAggState::Json(json) = &mut state.aggs[i] {
                        json.expire(ttl, state.last_write_ms);
                        if let Some(partial) = json_partials[i] {
                            json.merge_partial(partial, row, ttl)?;
                            continue;
                        }
                        let (value, key) =
                            json_columns[i].as_ref().expect("JSON aggregate columns");
                        json.update_with_ttl(
                            key.as_ref().and_then(|column| column.at(row)),
                            value.at(row),
                            retract,
                            ttl,
                        )?;
                        continue;
                    }
                    if let GroupAggState::List(list) = &mut state.aggs[i] {
                        if list_partials[i].is_some() || ordered_views[i].is_some() {
                            continue;
                        }
                        list.expire(ttl, state.last_write_ms);
                        let (value, separator) = list_columns[i].as_ref().expect("LISTAGG columns");
                        let separator = separator
                            .as_ref()
                            .map_or(Some(","), |column| column.at(row))
                            .expect("validated non-null LISTAGG separator");
                        result_changed[i] =
                            list.update_with_ttl(value.at(row), separator, retract, ttl);
                        continue;
                    }
                    if let GroupAggState::Ordered(ordered) = &mut state.aggs[i] {
                        if ordered.skips_value(
                            ordered_columns[i]
                                .as_ref()
                                .is_some_and(|column| column.is_null(row)),
                        ) {
                            result_changed[i] = false;
                            continue;
                        }
                        let value = ordered_columns[i]
                            .as_ref()
                            .expect("ordered value column")
                            .value(row)?;
                        if let Some(counts) = single_count_cols[i] {
                            ordered.merge_single(value, counts.value(row))?;
                        } else {
                            result_changed[i] = if let Some(append) = retained_modes[i] {
                                ordered.update_retained_distinct(
                                    value,
                                    retract,
                                    ttl,
                                    state.last_write_ms,
                                    append,
                                )?
                            } else {
                                ordered.update_with_ttl(value, retract, ttl, state.last_write_ms)?
                            };
                        }
                        continue;
                    }
                    // Two-phase AVG merge: fold the pre-summed sum partial and bump the count by the
                    // count partial. Empty/all-null bundles carry (0, 0). A NULL sum is a decimal
                    // overflow and must propagate even when retractions net the count to zero.
                    if let Some(counts) = merge_count_cols[i] {
                        if let Some(column) = &value_columns[i] {
                            let count = if counts.is_null(row) {
                                0
                            } else {
                                counts.value(row)
                            };
                            if sum_merges[i] {
                                let GroupAggState::Running { non_null, .. } = &mut state.aggs[i]
                                else {
                                    unreachable!("sum merge requires running state")
                                };
                                *non_null = non_null.wrapping_add(count);
                                continue;
                            }
                            match column.at(row) {
                                Some(num) => {
                                    if retract {
                                        state.aggs[i].retract_merged(num, count);
                                    } else {
                                        state.aggs[i].accumulate_merged(num, count);
                                    }
                                }
                                None => state.aggs[i].merge_overflowed(count, retract),
                            }
                        }
                        continue;
                    }
                    // String/timestamp MIN/MAX folds the value as a scalar into the Extremes multiset
                    // (skipping nulls — MIN/MAX ignore them), ordered by MinMaxKey.
                    if let Some(col_idx) = scalar_extreme_cols[i] {
                        let column = batch.column(col_idx);
                        if !column.is_null(row) {
                            if matches!(state.aggs[i], GroupAggState::Running { .. }) {
                                assert!(!retract, "running extrema require insert-only input");
                                state.aggs[i].accumulate_typed_extreme(
                                    column,
                                    row,
                                    java_string_columns[i]
                                        .as_ref()
                                        .and_then(|cache| cache.value(row)),
                                );
                                continue;
                            }
                            let scalar = ScalarValue::try_from_array(column, row)
                                .expect("non-numeric extreme scalar");
                            if retract {
                                state.aggs[i].retract_extreme(scalar);
                            } else {
                                state.aggs[i].accumulate_extreme(scalar);
                            }
                        }
                        continue;
                    }
                    // Two-phase distinct merge: fold the local bundle's (value, count) entries into
                    // the per-key set with multiplicities. The partials are insert-only, so a
                    // retracting row kind cannot reach this path.
                    if let Some((list, values, counts)) = view_cols[i] {
                        assert!(!retract, "distinct view partials are insert-only");
                        if ordered_views[i].is_some() {
                            continue;
                        }
                        let start = list.value_offsets()[row] as usize;
                        let end = list.value_offsets()[row + 1] as usize;
                        let column = view_values[i].as_ref().expect("distinct view reader");
                        for e in start..end {
                            if matches!(state.aggs[i], GroupAggState::Extremes { .. }) {
                                let value = ScalarValue::try_from_array(values, e)?;
                                state.aggs[i].merge_extreme_delta(
                                    MinMaxKey::from_scalar(&value),
                                    counts.value(e),
                                    false,
                                );
                            } else {
                                column.merge_delta(&mut state.aggs[i], e, counts.value(e), true);
                            }
                        }
                        continue;
                    }
                    // COUNT(DISTINCT x) (kind 7) folds the value itself, not a Num — read its scalar
                    // (skipping nulls, which DISTINCT ignores) and add/remove it from the value set.
                    if let Some(column) = &distinct_columns[i] {
                        result_changed[i] = if stock_distinct_counters {
                            column.update_stock(&mut state.aggs[i], row, retract, stock_append_only)
                        } else if preserved_states[i] {
                            column.merge_delta(
                                &mut state.aggs[i],
                                row,
                                if retract { -1 } else { 1 },
                                true,
                            )
                        } else {
                            column.update(&mut state.aggs[i], row, retract, 1)
                        };
                        continue;
                    }
                    match &value_columns[i] {
                        // COUNT(*): the value is ignored, so any number drives the count.
                        None => {
                            if retract {
                                state.aggs[i].retract(Num::I64(0));
                            } else {
                                state.aggs[i].accumulate(Num::I64(0));
                            }
                        }
                        Some(column) => {
                            if let Some(num) = column.at(row) {
                                if retract {
                                    state.aggs[i].retract(num);
                                } else {
                                    state.aggs[i].accumulate(num);
                                }
                            } else if zero_sum_merges[i] {
                                // A NULL SUM0 partial is an overflowed accumulator, not a NULL input.
                                if let GroupAggState::Running {
                                    agg: RunningAgg::AvgPartialSumDecimal { overflow, .. },
                                    ..
                                } = &mut state.aggs[i]
                                {
                                    *overflow = true;
                                }
                            }
                        }
                    }
                }
                for (source, value, write_hint) in retained_touches.drain(..) {
                    let targets = &retained_groups
                        .iter()
                        .find(|(group, _)| *group == source)
                        .unwrap()
                        .1;
                    let write = write_hint.unwrap_or_else(|| {
                        !retained_modes[source].unwrap()
                            || targets.iter().any(|&i| result_changed[i])
                    });
                    let present = targets
                        .iter()
                        .any(|&i| state.aggs[i].distinct_count(&value.0) != 0)
                        || view_cols[source].is_some()
                            && !retained_modes[source].unwrap()
                            && targets.len() > 1;
                    state.distinct_retention.as_mut().unwrap().finish(
                        source,
                        value,
                        write,
                        present,
                        ttl.now(),
                    );
                }
                if stock_append_only {
                    state.retain_append_presence();
                } else {
                    state.records = state.records.wrapping_add(match record_counts {
                        Some(counts) => {
                            if counts.is_null(row) {
                                0
                            } else {
                                counts.value(row)
                            }
                        }
                        None => {
                            if retract {
                                -1
                            } else {
                                1
                            }
                        }
                    });
                }
                if ttl.enabled() {
                    // Every processed row is a state write (Flink's accState.update), so it
                    // refreshes the group's TTL. Reads never do.
                    state.last_write_ms = ttl.now();
                }
                state.records != 0
            };

            // Deleted groups emit their cached preimage, so no surviving extreme needs a reseek.
            if self.has_retractable_extremes && group_alive {
                self.store.resolve_multiset_extremes(key)?;
            }

            if !self.mini_batch && group_alive {
                let state = self.store.get_mut(key).expect("key present");
                if distinct_ordered && prev.is_some() {
                    let mut previous = prev.take().expect("existing ordered output");
                    let mut changed =
                        ttl.enabled() || !crate::flink_float::record_row_reflexive(&previous);
                    for i in 0..num_agg {
                        if result_changed[i] {
                            let value = state.aggs[i].emit(&self.result_types[i]);
                            changed |= !crate::flink_float::record_equal(&previous[i], &value);
                            replacements[i] = Some(value);
                        }
                    }
                    if changed && self.generate_update_before {
                        output.push_ref(1, row, &previous);
                    }
                    for (old, replacement) in previous.iter_mut().zip(&mut replacements) {
                        if let Some(value) = replacement.take() {
                            *old = value;
                        }
                    }
                    if changed {
                        output.push_ref(2, row, &previous);
                    }
                    state.last_output_bytes = scalar_row_bytes(&previous);
                    state.last_output = Some(previous);
                } else if single_value {
                    let value = state.aggs[0].emit(&self.result_types[0]);
                    match prev {
                        None => output.push(0, row, [value]),
                        Some(prev)
                            if !crate::flink_float::record_equal(&value, &prev[0])
                                || ttl.enabled() =>
                        {
                            if self.generate_update_before {
                                output.push(1, row, prev);
                            }
                            output.push(2, row, [value]);
                        }
                        Some(_) => {}
                    }
                } else {
                    let new = output_of(state, &self.result_types)?;
                    match prev {
                        None => {
                            // +I — first row for the key; the emitted tuple seeds the cache.
                            state.last_output_bytes = scalar_row_bytes(&new);
                            output.push_ref(0, row, &new);
                            state.last_output = Some(new);
                        }
                        // With TTL on the no-change suppression is disabled: Flink always emits -U/+U
                        // so downstream state keeps refreshing instead of expiring too early.
                        Some(prev)
                            if !group_row_equal(
                                &new,
                                &prev,
                                &string_slots,
                                &group_string_caches(Some(state), &string_slots),
                                &previous_string_caches,
                            ) || ttl.enabled() =>
                        {
                            state.last_output_bytes = scalar_row_bytes(&new);
                            if self.generate_update_before {
                                output.push(1, row, prev); // -U — moved out of the cache, not recomputed
                            }
                            output.push_ref(2, row, &new); // +U
                            state.last_output = Some(new);
                        }
                        Some(_) => {
                            // Equal signed zeros can still differ in the next pre-update tuple.
                            state.last_output_bytes = scalar_row_bytes(&new);
                            state.last_output = Some(new);
                        }
                    }
                }
            } else if !self.mini_batch {
                // The last record for the key was retracted: delete the group, emitting -D only if
                // the key ever emitted (a new key whose first merged count1 nets to zero — Flink's
                // firstRow-and-empty case — is dropped silently).
                if let Some(prev) = prev {
                    output.push(3, row, prev); // -D
                }
                self.store.remove(key);
            }
            if track {
                // The touched group's footprint change, plus its key when created or deleted.
                let mut delta = -before;
                if let Some(state) = self.store.get(key) {
                    delta += group_key_state_bytes(state) as isize;
                    if !resident {
                        delta += byte_key_bytes(key) as isize;
                    }
                } else if resident {
                    delta -= byte_key_bytes(key) as isize;
                }
                self.memory.record(delta);
            }
            if !string_slots.is_empty() && output_start < output.rows.len() {
                let current = group_string_caches(self.store.get(key), &string_slots);
                for index in output_start..output.rows.len() {
                    let caches = if matches!(output.kinds[index], 1 | 3) {
                        &previous_string_caches
                    } else {
                        &current
                    };
                    for (column, cache) in string_outputs.iter_mut().zip(caches) {
                        column.push(cache.clone());
                    }
                }
            }
        }
        let GroupChanges {
            rows: out_rows,
            results: out_results,
            kinds: out_kinds,
        } = output;
        let staged_delta = staged_delta as isize + mapped_delta;
        self.staged_bytes = self
            .staged_bytes
            .checked_add_signed(staged_delta)
            .expect("staged aggregate accounting");
        if track {
            self.memory.record(staged_delta);
        }
        if !self.mini_batch {
            // Immediate mode: the batch is the whole bundle — the store may release what it
            // hydrated. Mini-batch bundles end in `flush_mini_batch` instead.
            self.store.end_bundle()?;
        }
        self.memory.record(self.store.footprint_delta());
        if !self.mini_batch {
            if let Some(bytes) = self.store.resident_bytes() {
                self.memory.set(bytes + self.staging_bytes());
            }
        }
        if self.store.owns_memory() {
            self.store.account_memory()?;
            self.memory.set(self.staging_bytes());
        }
        self.memory.account()?;

        // Mini-batch output is produced only by `flush_mini_batch`. Avoid constructing empty key
        // takes and result arrays on every physical push; the bridge only needs an importable empty
        // batch to preserve the existing update ABI.
        if self.mini_batch {
            return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
        }

        let indices = UInt32Array::from(out_rows);
        let mut fields: Vec<Field> = self
            .key_columns
            .iter()
            .enumerate()
            .map(|(position, &column)| group_key_field(batch, position, column))
            .collect();
        let mut columns: Vec<ArrayRef> = self
            .key_columns
            .iter()
            .map(|&column| {
                take(batch.column(column), &indices, None).expect("take group output key")
            })
            .collect();
        for (i, (rt, values)) in self.result_types.iter().zip(out_results).enumerate() {
            fields.push(collection_agg::output_field(
                format!("result{i}"),
                self.kinds[i],
                rt,
            ));
            columns.push(values.finish());
        }
        for (slot, caches) in string_slots.iter().zip(string_outputs) {
            if caches.iter().any(Option::is_some) {
                let cache = streamfusion_bridge::string_cache::string_cache_array(
                    caches.iter().map(|value| value.as_deref()),
                );
                fields.push(streamfusion_bridge::string_cache::string_cache_field(
                    self.key_columns.len() + slot,
                    cache.data_type().clone(),
                ));
                columns.push(cache);
            }
        }
        fields.push(Field::new(ROW_KIND_COLUMN, DataType::Int8, false));
        columns.push(Arc::new(Int8Array::from(out_kinds)));
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build group-by changelog batch"))
    }

    /// Finalizes the first-preimage/final-postimage transition for every key touched in the
    /// current logical mini-batch. Key columns are gathered directly from retained Arrow inputs;
    /// only one row per emitted transition is copied into the compact output.
    pub(crate) fn flush_mini_batch(&mut self) -> Result<RecordBatch, DataFusionError> {
        self.flush_mini_batch_at(self.last_input_ms)
    }

    pub(crate) fn flush_mini_batch_at(
        &mut self,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let batches = std::mem::take(&mut self.deferred_batches);
        self.draining_deferred = true;
        let stock_bundle = self.stock_retracting_bundle();
        let result = (|| {
            if stock_bundle {
                self.drain_stock_retracting_bundle(&batches, now_ms)?;
            }
            for (batch, bytes) in batches {
                let result = if stock_bundle {
                    Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
                } else {
                    self.update(&batch, now_ms)
                };
                drop(batch);
                self.deferred_bytes -= bytes;
                if self.memory.tracking() {
                    self.memory.forget(bytes);
                }
                result?;
                self.memory.account_shrink();
            }
            Ok::<(), DataFusionError>(())
        })();
        self.draining_deferred = false;
        self.deferred_keys = HashMap::default();
        if self.memory.tracking() {
            self.memory.forget(self.deferred_bytes);
        }
        self.deferred_bytes = 0;
        result?;
        self.finish_mini_batch()
    }

    fn finish_mini_batch(&mut self) -> Result<RecordBatch, DataFusionError> {
        if self.single_pending.rows > 0 {
            return self.finish_single_append();
        }
        if !self.mini_batch || self.staged_order.is_empty() {
            self.store.end_bundle()?;
            self.memory.account_shrink();
            return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
        }
        let mut order = std::mem::take(&mut self.staged_order);
        // Stock bundles iterate a cleared-but-not-shrunk HashMap of projected BinaryRow keys.
        // Arrival order can change a downstream rank's changelog even when final tables agree.
        let mut reservation = self.memory.temporary_reservation();
        if self.stock_append_only.is_some() {
            let mut hashes: Vec<_> = self
                .staged_key_batches
                .iter()
                .map(|batch| {
                    BinaryRowBatchEncoder::new(
                        batch,
                        &self.key_columns,
                        &self.key_timestamp_precisions,
                    )
                    .projected()
                })
                .collect();
            let mut map = JavaMapOrder::with_capacity(self.stock_bundle_capacity);
            for (index, key) in order.iter().enumerate() {
                let change = &self.staged_changes[key];
                let hash = hashes[change.key_batch].hash(change.key_row) as u32;
                map.insert(index, (hash ^ (hash >> 16)) as i32);
            }
            if let Some(reservation) = &mut reservation {
                reservation.try_grow(
                    map.bytes()
                        + order.len()
                            * (std::mem::size_of::<Option<ByteKey>>()
                                + std::mem::size_of::<ByteKey>()),
                )?;
            }
            self.stock_bundle_capacity = map.capacity();
            let mut keys: Vec<_> = order.into_iter().map(Some).collect();
            order = map
                .iter()
                .map(|index| keys[index].take().unwrap())
                .collect();
        }
        let changes = std::mem::take(&mut self.staged_changes);
        let key_batches = std::mem::take(&mut self.staged_key_batches);
        let num_agg = self.kinds.len();
        let mut key_rows: Vec<(usize, usize)> = Vec::new();
        let mut out_results: Vec<Vec<ScalarValue>> = vec![Vec::new(); num_agg];
        let mut out_kinds: Vec<i8> = Vec::new();
        let mut new_cache_bytes = 0usize;
        let string_slots = self.string_slots();
        let mut string_outputs: Vec<Vec<Option<Arc<[u16]>>>> =
            string_slots.iter().map(|_| Vec::new()).collect();

        let mut push = |kind: i8,
                        staged: &StagedGroupChange,
                        values: Vec<ScalarValue>,
                        caches: &[Option<Arc<[u16]>>]| {
            key_rows.push((staged.key_batch, staged.key_row));
            for (column, cache) in string_outputs.iter_mut().zip(caches) {
                column.push(cache.clone());
            }
            for (i, value) in values.into_iter().enumerate() {
                out_results[i].push(value);
            }
            out_kinds.push(kind);
        };

        // Staged keys were all written this bundle, so none can be expired here; a TTL shorter
        // than the bundle interval is degenerate and still only delays expiry to the next touch.
        let ttl_on = self.ttl_ms > 0 && self.ttl_emit_unchanged;
        let cache_output = self.kinds.as_slice() != [14] || self.filter_columns[0] >= 0;
        let mut numeric_views = std::mem::take(&mut self.numeric_views);
        let mut extreme_partials = std::mem::take(&mut self.extreme_partials);
        let mut list_partials = std::mem::take(&mut self.list_partials);
        let mut sum_partials = std::mem::take(&mut self.sum_partials);
        let ttl = StateTtl::new(self.ttl_ms, self.last_input_ms);
        for key in order {
            self.merge_stock_partial(&key)?;
            if let Some(buffers) = list_partials.remove(&key) {
                let state = self.store.get_mut(&key.0).expect("staged LISTAGG key");
                let before = if self.memory.tracking() {
                    group_key_state_bytes(state)
                } else {
                    0
                };
                for (i, buffer) in buffers.into_iter().enumerate() {
                    if let Some(buffer) = buffer {
                        let GroupAggState::List(list) = &mut state.aggs[i] else {
                            unreachable!()
                        };
                        list.merge(
                            buffer,
                            self.kinds[i] == group_aggregate_kind::LISTAGG_MERGE_WITH_SEPARATOR,
                            ttl,
                        );
                    }
                }
                if self.memory.tracking() {
                    self.memory
                        .record(group_key_state_bytes(state) as isize - before as isize);
                }
            }
            if let Some(buffers) = extreme_partials.remove(&key) {
                let state = self
                    .store
                    .get_mut(&key.0)
                    .expect("staged extreme key remains resident");
                let before = if self.memory.tracking() {
                    group_key_state_bytes(state)
                } else {
                    0
                };
                for (i, buffer) in buffers.into_iter().enumerate() {
                    if let Some(buffer) = buffer {
                        let GroupAggState::Mapped(mapped) = &mut state.aggs[i] else {
                            unreachable!("mapped global extreme")
                        };
                        mapped.merge(&buffer, ttl, state.last_write_ms);
                    }
                }
                if self.memory.tracking() {
                    self.memory
                        .record(group_key_state_bytes(state) as isize - before as isize);
                }
            }
            if let Some(buffers) = sum_partials.remove(&key) {
                let state = self
                    .store
                    .get_mut(&key.0)
                    .expect("staged sum key remains resident");
                for (i, buffer) in buffers.into_iter().enumerate() {
                    if let Some(buffer) = buffer {
                        let value = buffer.emit();
                        if value.is_null() {
                            if self.kinds[i] == group_aggregate_kind::AVG {
                                state.aggs[i].merge_overflowed(0, false);
                            }
                        } else {
                            state.aggs[i].accumulate_merged(
                                num_from_scalar(&value).expect("numeric sum partial"),
                                0,
                            );
                        }
                    }
                }
            }
            if let Some(buffers) = numeric_views.remove(&key) {
                let state = self
                    .store
                    .get_mut(&key.0)
                    .expect("staged numeric key remains resident");
                let before = if self.memory.tracking() {
                    group_key_state_bytes(state)
                } else {
                    0
                };
                for (source, buffer) in buffers.into_iter().enumerate() {
                    if let Some(buffer) = buffer {
                        let targets: Vec<_> = buffer
                            .counts
                            .iter()
                            .enumerate()
                            .filter_map(|(target, counts)| counts.as_ref().map(|_| target))
                            .collect();
                        let retained = ttl.enabled() && self.distinct_modes[source].is_some();
                        for &target in &targets {
                            if let GroupAggState::List(list) = &mut state.aggs[target] {
                                list.expire(ttl, state.last_write_ms);
                            }
                        }
                        for value in buffer.order.iter() {
                            if self.stock_global_merge {
                                for (target, set) in buffer.counts.iter().enumerate() {
                                    let count = if value.is_null() {
                                        buffer.order.null_count(target)
                                    } else {
                                        set.as_ref().map_or(0, |set| set.scalar_count(&value))
                                    };
                                    if count != 0 {
                                        DistinctColumn::merge_stock_scalar(
                                            &mut state.aggs[target],
                                            &value,
                                        );
                                    }
                                }
                                continue;
                            }
                            if value.is_null() {
                                continue;
                            }
                            let mut write = false;
                            if retained {
                                let key = ordered_retention::ValueKey(value.clone());
                                state
                                    .distinct_retention
                                    .get_or_insert_with(Default::default)
                                    .prepare_global(
                                        source,
                                        &key,
                                        &targets,
                                        &mut state.aggs,
                                        ttl,
                                        state.last_write_ms,
                                    );
                                write = !self.distinct_modes[source].unwrap()
                                    || targets.iter().any(|&target| {
                                        let old = state.aggs[target].distinct_count(&value);
                                        let delta = buffer.counts[target]
                                            .as_ref()
                                            .unwrap()
                                            .scalar_count(&value);
                                        old <= 0 && old.wrapping_add(delta) > 0
                                    });
                            }
                            for (target, set) in buffer.counts.iter().enumerate() {
                                let count = set.as_ref().map_or(0, |set| set.scalar_count(&value));
                                if count != 0 {
                                    if let GroupAggState::List(list) = &mut state.aggs[target] {
                                        let ScalarValue::Utf8(value) = &value else {
                                            unreachable!("LISTAGG membership type")
                                        };
                                        list.merge_distinct(
                                            value.as_deref(),
                                            buffer.separator.as_deref().unwrap(),
                                            count,
                                            ttl,
                                        );
                                    } else {
                                        state.aggs[target].merge_distinct(value.clone(), count);
                                    }
                                }
                            }
                            if retained {
                                let present = targets
                                    .iter()
                                    .any(|&target| state.aggs[target].distinct_count(&value) != 0)
                                    || !self.distinct_modes[source].unwrap() && targets.len() > 1;
                                state.distinct_retention.as_mut().unwrap().finish(
                                    source,
                                    ordered_retention::ValueKey(value),
                                    write,
                                    present,
                                    ttl.now(),
                                );
                            }
                        }
                    }
                }
                if self.memory.tracking() {
                    self.memory
                        .record(group_key_state_bytes(state) as isize - before as isize);
                }
            }
            let staged = &changes[&key];
            // Flink evaluates group liveness after every partial in this logical bundle merges.
            // A temporary zero count must not discard floating residuals or overflow history.
            if let Some(state) = self.store.get(&key.0).filter(|state| state.records == 0) {
                if self.memory.tracking() {
                    self.memory
                        .forget(byte_key_bytes(&key.0) + group_key_state_bytes(state));
                }
                self.store.remove(&key.0);
            }
            let new = self
                .store
                .get(&key.0)
                .map(|state| output_of(state, &self.result_types))
                .transpose()?;
            let current_caches = group_string_caches(self.store.get(&key.0), &string_slots);
            match (&staged.old, &new) {
                (None, Some(after)) => push(0, staged, after.clone(), &current_caches),
                (Some(before), None) => push(3, staged, before.clone(), &staged.string_caches),
                // The same TTL rule as immediate mode: no-change transitions are suppressed only
                // with retention off (Flink's MiniBatchGroupAggFunction gate).
                (Some(before), Some(after))
                    if !group_row_equal(
                        before,
                        after,
                        &string_slots,
                        &staged.string_caches,
                        &current_caches,
                    ) || ttl_on =>
                {
                    if self.generate_update_before {
                        push(1, staged, before.clone(), &staged.string_caches);
                    }
                    push(2, staged, after.clone(), &current_caches);
                }
                _ => {}
            }
            if cache_output {
                if let (Some(state), Some(after)) = (self.store.get_mut(&key.0), new) {
                    state.last_output_bytes = scalar_row_bytes(&after);
                    new_cache_bytes += state.last_output_bytes;
                    state.last_output = Some(after);
                }
            }
        }
        drop(push);

        let first = &key_batches[0];
        let mut fields: Vec<Field> = self
            .key_columns
            .iter()
            .enumerate()
            .map(|(position, &column)| group_key_field(first, position, column))
            .collect();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.key_columns.len() + num_agg + 1);
        for &column in &self.key_columns {
            let data: Vec<_> = key_batches
                .iter()
                .map(|batch| batch.column(column).to_data())
                .collect();
            let refs: Vec<_> = data.iter().collect();
            let mut gathered = MutableArrayData::new(refs, false, key_rows.len());
            for &(batch, row) in &key_rows {
                gathered.extend(batch, row, row + 1);
            }
            columns.push(make_array(gathered.freeze()));
        }
        for (i, result_type) in self.result_types.iter().enumerate() {
            fields.push(collection_agg::output_field(
                format!("result{i}"),
                self.kinds[i],
                result_type,
            ));
            columns.push(scalars_to_array(
                std::mem::take(&mut out_results[i]),
                result_type,
            ));
        }
        append_group_string_caches(
            &mut fields,
            &mut columns,
            self.key_columns.len(),
            &string_slots,
            string_outputs,
        );
        fields.push(Field::new(ROW_KIND_COLUMN, DataType::Int8, false));
        columns.push(Arc::new(Int8Array::from(out_kinds)));
        self.memory.forget(self.staged_bytes);
        self.staged_bytes = 0;
        if self.memory.tracking() {
            self.memory.record(new_cache_bytes as isize);
        }
        self.store.end_bundle()?;
        self.memory.record(self.store.footprint_delta());
        if self.store.owns_memory() {
            self.memory.set(self.staging_bytes());
        }
        self.memory.account()?;
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build mini-batch group-by changelog"))
    }
}

/// The raw keyed-state snapshot/restore surface. It walks the full resident map, so it exists only
/// on the memory backend — a persistent store checkpoints through its own commit path instead.
impl GroupAggregator {
    /// Serializes per-key state. A main batch carries `[key0.., records, state{i}, nonnull{i}…]` (the
    /// raw running value and non-null count for SUM/COUNT; a NULL placeholder for MIN/MAX), and a side
    /// batch per MIN/MAX aggregate carries its `[key0.., value, count]` multiset rows.
    #[cfg(test)]
    pub(crate) fn snapshot(&mut self) -> Vec<u8> {
        let selected: Vec<ByteKey> = self.store.keys().cloned().collect();
        self.snapshot_keys(&self.snapshot_layout(), &selected)
    }
}

struct GroupSnapshotLayout {
    kinds: Vec<i64>,
    value_types: Vec<DataType>,
    result_types: Vec<DataType>,
    state_types: Vec<DataType>,
    distinct_modes: Vec<Option<bool>>,
    preserve_distinct_state: Vec<bool>,
    ttl_on: bool,
}

impl GroupSnapshotLayout {
    fn wide_distinct_sum(&self, i: usize) -> bool {
        wide_distinct_sum(self.kinds[i], &self.value_types[i])
    }

    fn encode<'a>(
        &self,
        selected: impl Iterator<Item = (&'a ByteKey, &'a GroupKeyState)>,
    ) -> Vec<u8> {
        let num_agg = self.kinds.len();
        let mut encoded_keys: Vec<&[u8]> = Vec::new();
        let mut records: Vec<i64> = Vec::new();
        let mut write_timestamps: Vec<i64> = Vec::new();
        let mut state_columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); num_agg];
        let mut non_null_columns: Vec<Vec<i64>> = vec![Vec::new(); num_agg];
        let mut multiset_keys: Vec<Vec<&[u8]>> = vec![Vec::new(); num_agg];
        let mut multiset_values: Vec<Vec<ScalarValue>> = vec![Vec::new(); num_agg];
        let mut multiset_counts: Vec<Vec<i64>> = vec![Vec::new(); num_agg];
        let mut retained_keys = Vec::new();
        let mut retained_aggs = Vec::new();
        let mut retained_values = Vec::new();
        let mut distinct_keys = Vec::new();
        let mut distinct_sources = Vec::new();
        let mut distinct_values = Vec::new();
        let mut absent = Vec::new();
        for (key, state) in selected {
            if !state.accumulator_present {
                absent.push(key.0.as_ref());
            }
            encoded_keys.push(&key.0);
            records.push(state.records);
            write_timestamps.push(state.last_write_ms);
            if let Some(views) = &state.distinct_retention {
                for (source, bytes) in views.snapshots() {
                    distinct_keys.push(key.0.as_ref());
                    distinct_sources.push(source as i64);
                    distinct_values.push(bytes);
                }
            }
            for i in 0..num_agg {
                match &state.aggs[i] {
                    GroupAggState::Mapped(mapped) => {
                        state_columns[i].push(mapped.snapshot(&self.value_types[i]));
                        non_null_columns[i].push(0);
                    }
                    GroupAggState::Collection(collection) => {
                        state_columns[i].push(collection.snapshot());
                        non_null_columns[i].push(0);
                    }
                    GroupAggState::Json(json) => {
                        state_columns[i].push(json.snapshot());
                        non_null_columns[i].push(0);
                    }
                    GroupAggState::Percentile(state) => {
                        state_columns[i].push(state.snapshot());
                        non_null_columns[i].push(0);
                    }
                    GroupAggState::List(list) => {
                        state_columns[i].push(list.snapshot());
                        non_null_columns[i].push(0);
                    }
                    GroupAggState::Ordered(ordered) => {
                        if let Some(bytes) = ordered.retention_snapshot() {
                            retained_keys.push(key.0.as_ref());
                            retained_aggs.push(i as i64);
                            retained_values.push(bytes);
                        }
                        state_columns[i].push(ordered.snapshot_value());
                        non_null_columns[i].push(ordered.count());
                        for (value, count) in ordered.snapshot_entries() {
                            multiset_keys[i].push(&key.0);
                            multiset_values[i].push(value);
                            multiset_counts[i].push(count);
                        }
                    }
                    GroupAggState::Running { agg, non_null } => {
                        state_columns[i].push(agg.emit());
                        non_null_columns[i].push(*non_null);
                    }
                    GroupAggState::Extremes { counts, .. } => {
                        state_columns[i].push(null_scalar(&self.result_types[i]));
                        non_null_columns[i].push(0);
                        for (value, count) in counts.iter() {
                            multiset_keys[i].push(&key.0);
                            multiset_values[i].push(value.scalar(&self.result_types[i]));
                            multiset_counts[i].push(*count);
                        }
                    }
                    GroupAggState::Distinct { set, live } => {
                        state_columns[i].push(if self.preserve_distinct_state[i] {
                            ScalarValue::Int64(Some(*live))
                        } else {
                            null_scalar(&self.result_types[i])
                        });
                        non_null_columns[i].push(0);
                        for (value, count) in set.scalar_entries() {
                            multiset_keys[i].push(&key.0);
                            multiset_values[i].push(value); // the distinct value itself
                            multiset_counts[i].push(count);
                        }
                    }
                    GroupAggState::DistinctRunning { counts, agg, live } => {
                        // Wide decimal SUM and AVG overflow depends on arrival order.
                        if self.kinds[i] == group_aggregate_kind::AVG_DISTINCT
                            || self.wide_distinct_sum(i)
                            || self.preserve_distinct_state[i]
                        {
                            state_columns[i].push(agg.emit());
                            non_null_columns[i].push(*live);
                        } else {
                            state_columns[i].push(null_scalar(&self.result_types[i]));
                            non_null_columns[i].push(0);
                        }
                        for (value, count) in counts.scalar_entries() {
                            multiset_keys[i].push(&key.0);
                            multiset_values[i].push(value);
                            multiset_counts[i].push(count);
                        }
                    }
                }
            }
        }

        let mut fields = vec![Field::new("binary_key", DataType::Binary, false)];
        let mut columns: Vec<ArrayRef> = vec![Arc::new(
            arrow::array::BinaryArray::from_iter_values(encoded_keys.iter().copied()),
        )];
        fields.push(Field::new("records", DataType::Int64, false));
        columns.push(Arc::new(Int64Array::from(records)));
        for i in 0..num_agg {
            let mut field = Field::new(format!("state{i}"), self.state_types[i].clone(), true);
            let mut metadata = std::collections::HashMap::new();
            if self.wide_distinct_sum(i) {
                metadata.insert(
                    "streamfusion.distinct-running-state".to_owned(),
                    "1".to_owned(),
                );
            }
            if self.preserve_distinct_state[i] {
                metadata.insert(PRESERVED_DISTINCT_STATE.to_owned(), "1".to_owned());
            }
            if let Some(append) = self.distinct_modes[i] {
                metadata.insert(PRESERVED_DISTINCT_APPEND.to_owned(), append.to_string());
            }
            if !metadata.is_empty() {
                field = field.with_metadata(metadata);
            }
            fields.push(field);
            columns.push(scalars_to_array(
                std::mem::take(&mut state_columns[i]),
                &self.state_types[i],
            ));
            fields.push(Field::new(format!("nonnull{i}"), DataType::Int64, false));
            columns.push(Arc::new(Int64Array::from(std::mem::take(
                &mut non_null_columns[i],
            ))));
        }
        // The TTL timestamps ride a trailing column only while TTL is on, so a TTL-off snapshot
        // stays byte-identical to the pre-TTL format (and disabling TTL sheds the timestamps).
        if self.ttl_on {
            fields.push(Field::new(TTL_TS_COLUMN, DataType::Int64, false));
            columns.push(Arc::new(Int64Array::from(write_timestamps)));
        }
        let mut batches =
            vec![RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                .expect("main snapshot")];
        for i in 0..num_agg {
            // Kinds 10/11 write their (always empty) side batch too, so the frame layout matches
            // the retractable representation and a blob round-trips across the two.
            if matches!(
                self.kinds[i],
                group_aggregate_kind::MIN
                    | group_aggregate_kind::MAX
                    | group_aggregate_kind::COUNT_DISTINCT
                    | group_aggregate_kind::SUM_DISTINCT
                    | group_aggregate_kind::MIN_APPEND
                    | group_aggregate_kind::MAX_APPEND
                    | group_aggregate_kind::FIRST_VALUE_RETRACT
                    | group_aggregate_kind::LAST_VALUE_RETRACT
                    | group_aggregate_kind::AVG_DISTINCT
                    | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                    | group_aggregate_kind::FIRST_VALUE_DISTINCT
                    | group_aggregate_kind::LAST_VALUE_DISTINCT
                    | group_aggregate_kind::SUM_ZERO_DISTINCT
                    | group_aggregate_kind::MIN_MAPPED_PARTIAL
                    | group_aggregate_kind::MAX_MAPPED_PARTIAL
            ) {
                let mut f = vec![Field::new("binary_key", DataType::Binary, false)];
                let mut c: Vec<ArrayRef> = vec![Arc::new(
                    arrow::array::BinaryArray::from_iter_values(multiset_keys[i].iter().copied()),
                )];
                // MIN/MAX values take the aggregate's result type; a distinct value keeps its own type
                // (a COUNT's bigint result type does not describe it), inferred from the scalars.
                let values = std::mem::take(&mut multiset_values[i]);
                let value_array: ArrayRef = if matches!(
                    self.kinds[i],
                    group_aggregate_kind::COUNT_DISTINCT
                        | group_aggregate_kind::SUM_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                        | group_aggregate_kind::SUM_ZERO_DISTINCT
                ) {
                    if values.is_empty() {
                        new_empty_array(&DataType::Int64) // 0 rows — type is immaterial on restore
                    } else {
                        let data_type = values[0].data_type();
                        scalars_to_array(values, &data_type)
                    }
                } else {
                    scalars_to_array(values, &self.result_types[i])
                };
                f.push(Field::new("value", value_array.data_type().clone(), true));
                c.push(value_array);
                f.push(Field::new("count", DataType::Int64, false));
                c.push(Arc::new(Int64Array::from(std::mem::take(
                    &mut multiset_counts[i],
                ))));
                batches.push(
                    RecordBatch::try_new(Arc::new(Schema::new(f)), c).expect("multiset snapshot"),
                );
            }
        }
        if !retained_keys.is_empty() {
            batches.push(
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("ordered_retention_key", DataType::Binary, false),
                        Field::new("aggregate", DataType::Int64, false),
                        Field::new("retained_views", DataType::Binary, false),
                    ])),
                    vec![
                        Arc::new(arrow::array::BinaryArray::from_iter_values(retained_keys)),
                        Arc::new(Int64Array::from(retained_aggs)),
                        Arc::new(arrow::array::BinaryArray::from_iter_values(retained_values)),
                    ],
                )
                .expect("ordered retention snapshot extension"),
            );
        }
        if !distinct_keys.is_empty() {
            batches.push(
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new(RETAINED_DISTINCT_COLUMN, DataType::Binary, false),
                        Field::new("source", DataType::Int64, false),
                        Field::new("view", DataType::Binary, false),
                    ])),
                    vec![
                        Arc::new(arrow::array::BinaryArray::from_iter_values(distinct_keys)),
                        Arc::new(Int64Array::from(distinct_sources)),
                        Arc::new(arrow::array::BinaryArray::from_iter_values(distinct_values)),
                    ],
                )
                .unwrap(),
            );
        }
        if !absent.is_empty() {
            batches.push(
                RecordBatch::try_from_iter(vec![(
                    STOCK_ABSENT_ACCUMULATOR,
                    Arc::new(BinaryArray::from_iter_values(absent)) as ArrayRef,
                )])
                .unwrap(),
            );
        }
        write_framed(&batches)
    }
}

fn wide_distinct_sum(kind: i64, value_type: &DataType) -> bool {
    kind == group_aggregate_kind::SUM_ZERO_DISTINCT
        || kind == group_aggregate_kind::SUM_DISTINCT && ordered_distinct_type(value_type)
}

impl<S: KeyedStateStore<GroupKeyState>> GroupAggregator<S> {
    fn snapshot_layout(&self) -> GroupSnapshotLayout {
        GroupSnapshotLayout {
            kinds: self.kinds.clone(),
            value_types: self.value_types.clone(),
            result_types: self.result_types.clone(),
            state_types: self.state_types.clone(),
            distinct_modes: self.distinct_modes.clone(),
            preserve_distinct_state: self.preserve_distinct_state.clone(),
            ttl_on: self.ttl_ms > 0,
        }
    }

    fn snapshot_keys(&self, layout: &GroupSnapshotLayout, selected: &[ByteKey]) -> Vec<u8> {
        layout.encode(selected.iter().map(|key| {
            (
                key,
                self.store
                    .get(&key.0)
                    .expect("snapshot key remains in group state"),
            )
        }))
    }
}

struct GroupCheckpoint {
    layout: GroupSnapshotLayout,
    partitions: BTreeMap<i32, Vec<(ByteKey, Arc<GroupKeyState>)>>,
}

impl crate::state::heap_checkpoint::HeapCheckpointView for GroupCheckpoint {
    fn key_groups(&self) -> Vec<i32> {
        self.partitions.keys().copied().collect()
    }

    fn encode(&self, key_group: i32) -> Option<Vec<u8>> {
        let entries = self.partitions.get(&key_group)?;
        Some(
            self.layout
                .encode(entries.iter().map(|(key, state)| (key, state.as_ref()))),
        )
    }
}

impl GroupAggregator {
    pub(crate) fn capture_snapshot(
        &self,
        max_parallelism: usize,
    ) -> Option<impl crate::state::heap_checkpoint::HeapCheckpointView + 'static> {
        if self.staged_keys() != 0 || !self.deferred_batches.is_empty() {
            return None;
        }
        let mut partitions: BTreeMap<i32, Vec<(ByteKey, Arc<GroupKeyState>)>> = BTreeMap::new();
        for (key, state) in self.store.shared_values() {
            let group = flink_key_group(hash_bytes_by_words(&key.0), max_parallelism) as i32;
            partitions
                .entry(group)
                .or_default()
                .push((key.clone(), Arc::clone(state)));
        }
        Some(GroupCheckpoint {
            layout: self.snapshot_layout(),
            partitions,
        })
    }
}

impl GroupAggregator {
    /// Materializes every non-empty Flink key group once and transfers ownership to the caller.
    pub(crate) fn snapshot_partitions(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<u8>> {
        self.materialize_raw_keyed_snapshots(max_parallelism, timestamp_precisions);
        self.snapshot_cache
            .take()
            .expect("raw keyed snapshot cache")
            .snapshots
    }

    fn materialize_raw_keyed_snapshots(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) {
        assert_eq!(self.key_timestamp_precisions, timestamp_precisions);
        if self.snapshot_cache.as_ref().is_some_and(|cache| {
            cache.max_parallelism == max_parallelism
                && cache.timestamp_precisions.as_slice() == timestamp_precisions
        }) {
            return;
        }

        let selected: Vec<ByteKey> = self.store.keys().cloned().collect();
        let mut keys_by_group: std::collections::BTreeMap<i32, Vec<ByteKey>> =
            std::collections::BTreeMap::new();
        for key in selected {
            let group = flink_key_group(hash_bytes_by_words(&key.0), max_parallelism) as i32;
            keys_by_group.entry(group).or_default().push(key);
        }

        let layout = self.snapshot_layout();
        let snapshots = keys_by_group
            .iter()
            .map(|(&group, keys)| (group, self.snapshot_keys(&layout, keys)))
            .collect();
        self.snapshot_cache = Some(GroupSnapshotCache {
            max_parallelism,
            timestamp_precisions: timestamp_precisions.to_vec(),
            snapshots,
        });
    }

    pub(crate) fn restore(
        kinds: Vec<i64>,
        value_types: Vec<i64>,
        value_columns: Vec<i64>,
        key_columns: Vec<usize>,
        generate_update_before: bool,
        bytes: &[u8],
        restored_at_ms: i64,
    ) -> Self {
        let mut aggregator = GroupAggregator::new(
            kinds,
            value_types,
            value_columns,
            key_columns,
            generate_update_before,
        );
        aggregator.load_snapshot(bytes, restored_at_ms);
        aggregator
    }

    /// Rebuilds a single in-memory aggregator from the disjoint raw keyed-state payloads assigned
    /// to this subtask after restore/rescale.
    pub(crate) fn restore_partitions(
        kinds: Vec<i64>,
        value_types: Vec<i64>,
        value_columns: Vec<i64>,
        key_columns: Vec<usize>,
        generate_update_before: bool,
        snapshots: &[Vec<u8>],
        restored_at_ms: i64,
    ) -> Self {
        let mut merged = GroupAggregator::new(
            kinds,
            value_types,
            value_columns,
            key_columns,
            generate_update_before,
        );
        for bytes in snapshots {
            merged.load_snapshot(bytes, restored_at_ms);
        }
        merged
    }
}

impl<S: KeyedStateStore<GroupKeyState>> GroupAggregator<S> {
    fn wide_distinct_sum(&self, i: usize) -> bool {
        wide_distinct_sum(self.kinds[i], &self.value_types[i])
    }

    /// Decodes one raw key-group snapshot blob into the backing store through the state seam, so
    /// the same decode serves the memory rebuild and the typed persistent import.
    fn load_snapshot(&mut self, bytes: &[u8], restored_at_ms: i64) {
        let num_agg = self.kinds.len();
        let batches = read_framed(bytes);
        if batches.is_empty() {
            return;
        }
        // Main batch: BinaryRow key, records, then (state, nonnull) per aggregate, then the TTL
        // timestamps when the writer had TTL on. A pre-TTL snapshot restored into a TTL'd operator
        // stamps every group with the restore time — a full retention from now, Flink's
        // enable-TTL migration — instead of 0, which would expire everything on first touch.
        let main = &batches[0];
        for i in 0..num_agg {
            self.bind_ordered_value_type(i, main.column(2 + 2 * i).data_type());
        }
        let preserved_distinct: Vec<_> = (0..num_agg)
            .map(|i| {
                self.kinds[i] == group_aggregate_kind::AVG_DISTINCT
                    || main
                        .schema()
                        .field(2 + 2 * i)
                        .metadata()
                        .get(PRESERVED_DISTINCT_STATE)
                        .is_some_and(|version| version == "1")
                    || (self.wide_distinct_sum(i)
                        && main
                            .schema()
                            .field(2 + 2 * i)
                            .metadata()
                            .get("streamfusion.distinct-running-state")
                            .is_some_and(|version| version == "1"))
            })
            .collect();
        for i in 0..num_agg {
            self.preserve_distinct_state[i] |= main
                .schema()
                .field(2 + 2 * i)
                .metadata()
                .get(PRESERVED_DISTINCT_STATE)
                .is_some_and(|version| version == "1");
        }
        for i in 0..num_agg {
            if let Some(append) = main
                .schema()
                .field(2 + 2 * i)
                .metadata()
                .get(PRESERVED_DISTINCT_APPEND)
            {
                self.distinct_modes[i] =
                    Some(append.parse().expect("retained DISTINCT input mode"));
            }
        }
        let retained_modes = self.distinct_modes.clone();
        let write_timestamps = (main.num_columns() > 2 + 2 * num_agg).then(|| {
            assert_eq!(
                main.schema().field(2 + 2 * num_agg).name(),
                TTL_TS_COLUMN,
                "group snapshot schema"
            );
            column_i64(main, TTL_TS_COLUMN)
        });
        if write_timestamps.is_none() {
            assert_eq!(main.num_columns(), 2 + 2 * num_agg, "group snapshot schema");
        }
        let keys = main
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .expect("group snapshot binary keys");
        let records = column_i64(main, "records");
        for row in 0..main.num_rows() {
            let key = ByteKey::from(keys.value(row));
            let state = self.create(key);
            state.records = records.value(row);
            state.last_write_ms = write_timestamps
                .as_ref()
                .map_or(restored_at_ms, |ts| ts.value(row));
            for i in 0..num_agg {
                if let GroupAggState::Mapped(mapped) = &mut state.aggs[i] {
                    mapped
                        .restore(ScalarValue::try_from_array(main.column(2 + 2 * i), row).unwrap());
                }
                if let GroupAggState::Collection(collection) = &mut state.aggs[i] {
                    collection
                        .restore(
                            ScalarValue::try_from_array(main.column(2 + 2 * i), row)
                                .expect("collection snapshot column"),
                        )
                        .expect("collection snapshot state");
                }
                if let GroupAggState::Percentile(percentile) = &mut state.aggs[i] {
                    percentile
                        .restore(
                            ScalarValue::try_from_array(main.column(2 + 2 * i), row)
                                .expect("PERCENTILE snapshot column"),
                        )
                        .expect("PERCENTILE snapshot state");
                }
                if let GroupAggState::Json(json) = &mut state.aggs[i] {
                    json.restore(
                        ScalarValue::try_from_array(main.column(2 + 2 * i), row)
                            .expect("JSON snapshot column"),
                    )
                    .expect("JSON snapshot state");
                }
                if let GroupAggState::List(list) = &mut state.aggs[i] {
                    list.restore(
                        ScalarValue::try_from_array(main.column(2 + 2 * i), row)
                            .expect("LISTAGG snapshot column"),
                    )
                    .expect("LISTAGG snapshot state");
                }
                if let GroupAggState::Ordered(ordered) = &mut state.aggs[i] {
                    ordered.restore_value(
                        ScalarValue::try_from_array(main.column(2 + 2 * i), row)
                            .expect("ordered state scalar"),
                        main.column(3 + 2 * i)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("ordered count")
                            .value(row),
                    );
                }
                if preserved_distinct[i] {
                    if let GroupAggState::Ordered(ordered) = &mut state.aggs[i] {
                        if let Some(append) = retained_modes[i] {
                            ordered.enable_distinct_retention(append, state.last_write_ms);
                        }
                    }
                    if let GroupAggState::Distinct { live, .. } = &mut state.aggs[i] {
                        let ScalarValue::Int64(Some(value)) =
                            ScalarValue::try_from_array(main.column(2 + 2 * i), row).unwrap()
                        else {
                            unreachable!("retained distinct count")
                        };
                        *live = value;
                    }
                    if let GroupAggState::DistinctRunning { agg, live, .. } = &mut state.aggs[i] {
                        agg.restore_value(
                            &ScalarValue::try_from_array(main.column(2 + 2 * i), row)
                                .expect("distinct running sum"),
                        );
                        *live = main
                            .column(3 + 2 * i)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("distinct running count")
                            .value(row);
                    }
                }
                if let GroupAggState::Running { agg, non_null } = &mut state.aggs[i] {
                    let scalar = ScalarValue::try_from_array(main.column(2 + 2 * i), row)
                        .expect("group state scalar");
                    agg.restore_value(&scalar);
                    *non_null = main
                        .column(3 + 2 * i)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("nonnull int64")
                        .value(row);
                }
            }
        }
        // One side batch per MIN/MAX or DISTINCT aggregate: BinaryRow key, value, count.
        let mut frame = 1;
        for i in 0..num_agg {
            if !matches!(
                self.kinds[i],
                group_aggregate_kind::MIN
                    | group_aggregate_kind::MAX
                    | group_aggregate_kind::COUNT_DISTINCT
                    | group_aggregate_kind::SUM_DISTINCT
                    | group_aggregate_kind::MIN_APPEND
                    | group_aggregate_kind::MAX_APPEND
                    | group_aggregate_kind::FIRST_VALUE_RETRACT
                    | group_aggregate_kind::LAST_VALUE_RETRACT
                    | group_aggregate_kind::AVG_DISTINCT
                    | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                    | group_aggregate_kind::FIRST_VALUE_DISTINCT
                    | group_aggregate_kind::LAST_VALUE_DISTINCT
                    | group_aggregate_kind::SUM_ZERO_DISTINCT
                    | group_aggregate_kind::MIN_MAPPED_PARTIAL
                    | group_aggregate_kind::MAX_MAPPED_PARTIAL
            ) {
                continue;
            }
            let side = &batches[frame];
            frame += 1;
            assert_eq!(side.num_columns(), 3, "group side snapshot schema");
            let keys = side
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .expect("group side snapshot binary keys");
            let values = side.column(1);
            let counts = column_i64(side, "count");
            for row in 0..side.num_rows() {
                let key = keys.value(row);
                let value = ScalarValue::try_from_array(values, row).expect("multiset value");
                if let Some(state) = self.store.get_mut(key) {
                    if preserved_distinct[i] {
                        match &mut state.aggs[i] {
                            GroupAggState::DistinctRunning { counts: set, .. }
                            | GroupAggState::Distinct { set, .. } => {
                                set.insert_imported(value, counts.value(row))
                            }
                            GroupAggState::Ordered(ordered) => {
                                ordered.restore_distinct_entry(value, counts.value(row))
                            }
                            _ => unreachable!("preserved distinct state"),
                        }
                    } else {
                        state.aggs[i].import_multiset_entry(value, counts.value(row));
                    }
                }
            }
        }
        for row in 0..main.num_rows() {
            let state = self
                .store
                .get_mut(keys.value(row))
                .expect("restored ordered group");
            for i in 0..num_agg {
                if let GroupAggState::Ordered(ordered) = &mut state.aggs[i] {
                    if let Some(append) = retained_modes[i] {
                        ordered.enable_distinct_retention(append, state.last_write_ms);
                    }
                }
            }
        }
        for retained in &batches[frame..] {
            if retained.schema().field(0).name() == STOCK_ABSENT_ACCUMULATOR {
                assert_eq!(
                    retained.num_columns(),
                    1,
                    "absent stock accumulator extension"
                );
                let keys = retained
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                for key in keys.iter() {
                    let state = self
                        .store
                        .get_mut(key.expect("absent accumulator key"))
                        .expect("orphan group");
                    assert_eq!(state.records, 0, "absent stock accumulator record count");
                    state.accumulator_present = false;
                }
                continue;
            }
            let distinct = retained.schema().field(0).name() == RETAINED_DISTINCT_COLUMN;
            assert!(distinct || retained.schema().field(0).name() == "ordered_retention_key");
            let keys = retained
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .unwrap();
            let indices = retained
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let values = retained
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .unwrap();
            for row in 0..retained.num_rows() {
                let state = self
                    .store
                    .get_mut(keys.value(row))
                    .expect("retained ordered group");
                if distinct {
                    state
                        .distinct_retention
                        .get_or_insert_with(Default::default)
                        .restore_view(indices.value(row) as usize, values.value(row));
                } else {
                    let GroupAggState::Ordered(ordered) =
                        &mut state.aggs[indices.value(row) as usize]
                    else {
                        unreachable!("retained ordered aggregate")
                    };
                    ordered.restore_retention(values.value(row));
                }
            }
        }
        let retained_sources: Vec<_> = (0..num_agg)
            .filter(|&i| self.distinct_modes[i].is_some() && self.distinct_view_columns[i] < 0)
            .map(|i| (i, self.distinct_arguments(i)))
            .collect();
        for row in 0..main.num_rows() {
            let state = self.store.get_mut(keys.value(row)).expect("restored group");
            if self.ttl_ms > 0 {
                for agg in &mut state.aggs {
                    if let GroupAggState::Mapped(mapped) = agg {
                        mapped.seed_clocks(state.last_write_ms);
                    }
                }
            }
            for &(_, column) in &retained_sources {
                let source = retained_sources
                    .iter()
                    .find(|(_, value)| *value == column)
                    .unwrap()
                    .0;
                let views = state
                    .distinct_retention
                    .get_or_insert_with(Default::default);
                if views.contains_view(source) {
                    continue;
                }
                let mut values = Vec::new();
                for &(target, other_column) in &retained_sources {
                    if column == other_column {
                        values.extend(state.aggs[target].distinct_entries());
                    }
                }
                for (value, _) in values {
                    views.seed(source, value, state.last_write_ms);
                }
            }
        }
    }
}

#[cfg(feature = "rocksdb-state")]
impl GroupAggregator<RocksGroupStore> {
    pub(crate) fn migrate_legacy_snapshot_store(
        &mut self,
        now_ms: i64,
    ) -> Result<(), DataFusionError> {
        if self.kinds.iter().any(|kind| {
            matches!(
                *kind,
                group_aggregate_kind::MIN_MAPPED_PARTIAL | group_aggregate_kind::MAX_MAPPED_PARTIAL
            )
        }) {
            if let Some(reader) = self.store.legacy_snapshot_reader()? {
                reader.migrate(|partitions, _timer| self.import_partitions(partitions, now_ms))?;
            }
        }
        Ok(())
    }

    /// Decodes restored blob key groups once at open and writes them through the typed store, so
    /// a canonical or raw restore continues on the direct persistent path.
    pub(crate) fn import_partitions(
        &mut self,
        snapshots: &[Vec<u8>],
        restored_at_ms: i64,
    ) -> Result<(), DataFusionError> {
        for bytes in snapshots {
            self.load_snapshot(bytes, restored_at_ms);
            self.store.end_bundle()?;
            if let Some(bytes) = self.store.resident_bytes() {
                self.memory.set(bytes + self.staging_bytes());
                self.memory.account()?;
            }
        }
        Ok(())
    }

    pub(crate) fn canonical_partitions(
        &mut self,
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        let keys = self.store.canonical_keys_by_group()?;
        let layout = self.snapshot_layout();
        let partitions = keys
            .iter()
            .map(|(&group, selected)| (group, self.snapshot_keys(&layout, selected)))
            .collect();
        self.store.finish_canonical_scan();
        Ok(partitions)
    }
}

/// Local half of two-phase non-windowed `GROUP BY`: a transient mini-batch pre-aggregate. It folds
/// each incoming (insert-only) batch into per-key accumulators held in memory and, on a flush (driven
/// by the mini-batch marker, a size trigger, or a pre-checkpoint drain on the JVM side), emits one
/// partial row per buffered key — `[key0.., partial0..]`, no `$row_kind$` (insert-only) — the
/// intermediate accumulator the stateful global half then merges. The buffer is transient: it is
/// always drained before a checkpoint barrier, so nothing is persisted here (the global keeps the
/// durable state). This mirrors Flink's `MapBundleOperator` + `MiniBatchLocalGroupAggFunction` and
/// RisingWave's stateless two-phase local. SUM/MIN/MAX emit NULL for an all-null group; COUNT(*)
/// counts rows. Wide decimal DISTINCT views preserve the host's group-map emission order;
/// other partials follow first appearance across buffered batches.
pub(crate) struct LocalGroupAggregator {
    stock_append_distinct: bool,
    stock_mini_batch_order: bool,
    single: Option<local_single::LocalSingleValue>,
    kinds: Vec<i64>,
    retracting_extremes: Vec<bool>,
    value_types: Vec<DataType>,
    accumulator_types: Vec<DataType>,
    value_columns: Vec<i64>,
    // Per-aggregate FILTER column index (the boolean the host computes for `AGG(x) FILTER (WHERE p)`),
    // or -1 for an unfiltered aggregate. A row folds into aggregate i only when its filter is TRUE;
    // the global merge is filter-blind because the partials are already filtered here.
    filter_columns: Vec<i64>,
    auxiliary_columns: Vec<i64>,
    argument_separators: Vec<Option<String>>,
    key_columns: Vec<usize>,
    key_timestamp_precisions: Vec<i32>,
    result_types: Vec<DataType>,
    // Per distinct view column (trailing the partials, in Flink's declared order), the index of the
    // aggregate whose distinct set backs it — the flush emits that set's (value, count) entries as a
    // list column for the global to merge. Empty when no aggregate is distinct.
    distinct_view_sources: Vec<i64>,
    ordered_view_groups: Vec<Vec<usize>>,
    order: Vec<LocalGroupKey>,
    group_order: Option<JavaMapOrder<usize>>,
    states: HashMap<ByteKey, LocalGroupEntry>,
    scalar_states: HashMap<GroupKey, LocalGroupEntry>,
    cached_states: Vec<Vec<GroupAggState>>,
    cached_state_bytes: usize,
    key_converter: Option<RowConverter>,
    key_batches: Vec<RecordBatch>,
    key_mode: Option<LocalKeyMode>,
    key_types: Vec<DataType>,
    pub(crate) memory: OperatorMemory,
}

struct LocalGroupEntry {
    numeric_orders: Option<Box<Vec<NumericMapOrder>>>,
    states: Vec<GroupAggState>,
    key_batch: usize,
    key_row: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalKeyMode {
    Scalar,
    ArrowRow,
    FlinkBinary,
}

enum LocalGroupKey {
    Byte(ByteKey),
    Scalar(GroupKey),
}

/// Estimated footprint of one buffered local-aggregate entry: the key is held twice (the states map
/// and the first-appearance order), plus the per-aggregate partial states.
fn numeric_order_bytes(orders: &Option<Box<Vec<NumericMapOrder>>>) -> usize {
    orders.as_ref().map_or(0, |orders| {
        std::mem::size_of::<Vec<NumericMapOrder>>()
            + orders.iter().map(NumericMapOrder::bytes).sum::<usize>()
            + (orders.capacity() - orders.len()) * std::mem::size_of::<NumericMapOrder>()
    })
}

fn local_entry_state_bytes(entry: &LocalGroupEntry) -> usize {
    std::mem::size_of::<LocalGroupEntry>()
        + numeric_order_bytes(&entry.numeric_orders)
        + entry.states.iter().map(local_state_bytes).sum::<usize>()
}

fn local_state_bytes(state: &GroupAggState) -> usize {
    match state {
        GroupAggState::Distinct { set, .. }
        | GroupAggState::DistinctRunning { counts: set, .. } => {
            std::mem::size_of::<GroupAggState>() + set.capacity_bytes()
        }
        _ => group_agg_state_bytes(state),
    }
}

/// The struct fields of one distinct-view entry: the distinct value and its in-bundle multiplicity.
fn distinct_entry_fields(value_type: &DataType) -> arrow::datatypes::Fields {
    vec![
        Arc::new(Field::new("value", value_type.clone(), true)),
        Arc::new(Field::new("count", DataType::Int64, false)),
    ]
    .into()
}

impl LocalGroupAggregator {
    pub(crate) fn configure_arguments(&mut self, columns: Vec<i64>) {
        assert_eq!(columns.len(), self.kinds.len(), "local argument arity");
        assert!(
            self.key_types.is_empty(),
            "local arguments must be configured before input"
        );
        self.auxiliary_columns = columns;
        self.rebuild_ordered_view_groups();
    }

    fn rebuild_ordered_view_groups(&mut self) {
        self.ordered_view_groups.clear();
        let mut arguments = Vec::new();
        for (i, &kind) in self.kinds.iter().enumerate() {
            let argument = (self.value_columns[i], self.auxiliary_columns[i]);
            if ((matches!(
                kind,
                group_aggregate_kind::SUM_DISTINCT
                    | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                    | group_aggregate_kind::SUM_ZERO_DISTINCT
            ) && ordered_distinct_type(&self.value_types[i]))
                || matches!(
                    kind,
                    group_aggregate_kind::LISTAGG_DISTINCT_APPEND
                        | group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
                ))
                && !arguments.contains(&argument)
            {
                arguments.push(argument);
                let sources: Vec<_> = self
                    .distinct_view_sources
                    .iter()
                    .map(|&source| source as usize)
                    .filter(|&source| {
                        (self.value_columns[source], self.auxiliary_columns[source]) == argument
                    })
                    .collect();
                if !sources.is_empty() {
                    self.ordered_view_groups.push(sources);
                }
            }
        }
    }

    pub(crate) fn new(
        kinds: Vec<i64>,
        value_types: Vec<i64>,
        value_columns: Vec<i64>,
        filter_columns: Vec<i64>,
        key_columns: Vec<usize>,
        distinct_view_sources: Vec<i64>,
    ) -> Self {
        let retracting_extremes = kinds
            .iter()
            .map(|kind| {
                matches!(
                    *kind,
                    group_aggregate_kind::MIN_MAPPED_PARTIAL
                        | group_aggregate_kind::MAX_MAPPED_PARTIAL
                )
            })
            .collect::<Vec<_>>();

        let value_types: Vec<DataType> = value_types.iter().map(|&c| value_data_type(c)).collect();
        let accumulator_types = kinds
            .iter()
            .zip(&value_types)
            .map(|(&kind, ty)| ordered_value::accumulator_type(kind, ty))
            .collect();
        let result_types = kinds
            .iter()
            .zip(&value_types)
            .map(|(&kind, vt)| {
                if list_agg::is_merge(kind) {
                    list_agg::partial_type()
                } else if json_agg::is_object_merge(kind) {
                    json_agg::object_partial_type()
                } else if kind == group_aggregate_kind::SINGLE_VALUE_COUNT {
                    DataType::Int32
                } else if is_list_agg(kind)
                    || is_ordered_value(kind)
                    || matches!(
                        kind,
                        group_aggregate_kind::MIN_MAPPED_PARTIAL
                            | group_aggregate_kind::MAX_MAPPED_PARTIAL
                    )
                {
                    vt.clone()
                } else {
                    RunningAgg::new(kind, vt).result_type()
                }
            })
            .collect();
        let filter_columns = if filter_columns.is_empty() {
            vec![-1; kinds.len()]
        } else {
            filter_columns
        };
        let mut ordered_view_groups = Vec::new();
        let mut columns = Vec::new();
        for (i, &kind) in kinds.iter().enumerate() {
            if (matches!(
                kind,
                group_aggregate_kind::SUM_DISTINCT
                    | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                    | group_aggregate_kind::SUM_ZERO_DISTINCT
            ) && ordered_distinct_type(&value_types[i])
                || matches!(
                    kind,
                    group_aggregate_kind::LISTAGG_DISTINCT_APPEND
                        | group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
                ))
                && !columns.contains(&value_columns[i])
            {
                columns.push(value_columns[i]);
                let sources: Vec<usize> = distinct_view_sources
                    .iter()
                    .map(|&source| source as usize)
                    .filter(|&source| value_columns[source] == value_columns[i])
                    .collect();
                if !sources.is_empty() {
                    ordered_view_groups.push(sources);
                }
            }
        }
        let auxiliary_columns = vec![-1; kinds.len()];
        LocalGroupAggregator {
            stock_append_distinct: false,
            stock_mini_batch_order: false,
            single: local_single::LocalSingleValue::for_aggregates(
                &kinds,
                &value_columns,
                &filter_columns,
                &distinct_view_sources,
            ),
            kinds,
            retracting_extremes,
            value_types,
            accumulator_types,
            value_columns,
            filter_columns,
            argument_separators: vec![None; auxiliary_columns.len()],
            auxiliary_columns,
            key_timestamp_precisions: vec![-1; key_columns.len()],
            key_columns,
            result_types,
            distinct_view_sources,
            ordered_view_groups,
            order: Vec::new(),
            group_order: None,
            states: HashMap::default(),
            scalar_states: HashMap::default(),
            cached_states: Vec::new(),
            cached_state_bytes: 0,
            key_converter: None,
            key_batches: Vec::new(),
            key_mode: None,
            key_types: Vec::new(),
            memory: OperatorMemory::unaccounted(),
        }
    }

    fn new_states(&mut self, append_only: bool) -> Vec<GroupAggState> {
        if let Some(states) = self.cached_states.pop() {
            let bytes = states.iter().map(local_state_bytes).sum::<usize>();
            self.cached_state_bytes -= bytes;
            if self.memory.tracking() {
                self.memory.record(-(bytes as isize));
            }
            return states;
        }
        self.kinds
            .iter()
            .zip(&self.accumulator_types)
            .enumerate()
            .map(|(i, (&kind, vt))| {
                GroupAggState::new_local(kind, vt, append_only && !self.retracting_extremes[i])
            })
            .collect()
    }

    fn cached_bytes(&self) -> usize {
        self.cached_state_bytes
            + self.cached_states.capacity() * std::mem::size_of::<Vec<GroupAggState>>()
    }

    fn discard_cached_states(&mut self) {
        let bytes = self.cached_bytes();
        self.cached_states = Vec::new();
        self.cached_state_bytes = 0;
        self.memory.forget(bytes);
    }

    fn recycle_states(&mut self, mut states: Vec<GroupAggState>) {
        let max_entries = if self.kinds.iter().any(|kind| {
            matches!(
                *kind,
                group_aggregate_kind::SINGLE_VALUE | group_aggregate_kind::SINGLE_VALUE_COUNT
            )
        }) {
            4096
        } else {
            128
        };
        if states.is_empty()
            || self.cached_states.len() >= max_entries
            || !states.iter().zip(&self.kinds).all(|(state, kind)| {
                matches!(
                    state,
                    GroupAggState::Distinct { .. } | GroupAggState::DistinctRunning { .. }
                ) || matches!(
                    *kind,
                    group_aggregate_kind::SINGLE_VALUE | group_aggregate_kind::SINGLE_VALUE_COUNT
                ) && matches!(state, GroupAggState::Ordered(_))
            })
        {
            return;
        }
        let bytes = states.iter().map(local_state_bytes).sum::<usize>();
        let next_capacity = if self.cached_states.len() == self.cached_states.capacity() {
            (self.cached_states.capacity() * 2).max(4)
        } else {
            self.cached_states.capacity()
        };
        if self.cached_state_bytes
            + bytes
            + next_capacity * std::mem::size_of::<Vec<GroupAggState>>()
            > 1024 * 1024
        {
            return;
        }
        for ((state, &kind), value_type) in states
            .iter_mut()
            .zip(&self.kinds)
            .zip(&self.accumulator_types)
        {
            match state {
                GroupAggState::Distinct { set, live } => {
                    set.clear();
                    *live = 0;
                }
                GroupAggState::DistinctRunning { counts, live, agg } => {
                    counts.clear();
                    *live = 0;
                    *agg = RunningAgg::new(kind, value_type);
                }
                GroupAggState::Ordered(ordered) => {
                    *ordered = OrderedValueState::new(kind, value_type);
                }
                _ => unreachable!(),
            }
        }
        self.cached_state_bytes += states.iter().map(local_state_bytes).sum::<usize>();
        self.cached_states.push(states);
    }

    fn new_numeric_orders(&self) -> Option<Box<Vec<NumericMapOrder>>> {
        (!self.ordered_view_groups.is_empty()).then(|| {
            Box::new(
                self.ordered_view_groups
                    .iter()
                    .map(|sources| NumericMapOrder::new(&self.value_types[sources[0]]))
                    .collect(),
            )
        })
    }

    pub(crate) fn with_key_timestamp_precisions(mut self, precisions: Vec<i32>) -> Self {
        self.key_timestamp_precisions = precisions;
        self
    }

    fn note_group_order(&mut self, hash: Option<i32>) {
        if let Some(hash) = hash {
            let before = self.group_order.as_ref().map_or(0, JavaMapOrder::bytes);
            let order = self
                .group_order
                .get_or_insert_with(|| JavaMapOrder::with_capacity(16));
            let hash = hash as u32;
            // BinaryRow tree ties use nondeterministic JVM identity. Insertion ranks choose
            // one valid identity ordering; distinct hashes preserve the deterministic order.
            order.insert(self.order.len(), (hash ^ (hash >> 16)) as i32);
            if self.memory.tracking() {
                self.memory.record((order.bytes() - before) as isize);
            }
        }
    }

    /// Bounds the buffered partials by a task off-heap budget (negative = unaccounted). The buffer
    /// drains at every mini-batch flush, but a high-cardinality interval can still spike.
    pub(crate) fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        let current = self
            .states
            .iter()
            .map(|(key, entry)| byte_key_bytes(&key.0) * 2 + local_entry_state_bytes(entry))
            .sum::<usize>()
            + self
                .scalar_states
                .iter()
                .map(|(key, entry)| group_key_bytes(key) * 2 + local_entry_state_bytes(entry))
                .sum::<usize>()
            + self.group_order.as_ref().map_or(0, JavaMapOrder::bytes)
            + self.cached_bytes()
            + self
                .single
                .as_ref()
                .map_or(0, local_single::LocalSingleValue::bytes);
        self.memory
            .attach("local-group-aggregate", budget_bytes, current)?;
        Ok(self)
    }

    /// Folds the batch's rows into the buffered per-key accumulators, honoring each row's `RowKind`
    /// when the input is a retracting changelog (a -U/-D subtracts, exactly Flink's local retract
    /// path — the admitted COUNT/AVG accumulators are layout-invariant under retraction, so a
    /// bundle's partial can go negative and the global's merge folds it back out). Nothing is
    /// emitted until a flush.
    pub(crate) fn update(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        let canonical = string_input::canonical(batch)?;
        let batch = canonical.as_ref();
        for i in 0..self.kinds.len() {
            if self.value_types[i] == DataType::Null
                && self.kinds[i] == group_aggregate_kind::COUNT_DISTINCT
            {
                let data_type = batch
                    .column(self.value_columns[i] as usize)
                    .data_type()
                    .clone();
                self.value_types[i] = data_type.clone();
                self.accumulator_types[i] = data_type;
            }
        }
        if let Some(single) = &mut self.single {
            return single.update(
                batch,
                &self.key_columns,
                self.value_columns[0] as usize,
                &mut self.memory,
            );
        }
        let n = batch.num_rows();
        let num_agg = self.kinds.len();
        let string_caches: Vec<_> = self
            .value_columns
            .iter()
            .map(|&column| {
                (column >= 0)
                    .then(|| {
                        streamfusion_bridge::string_cache::string_cache_column(
                            batch,
                            column as usize,
                        )
                    })
                    .flatten()
                    .map(streamfusion_bridge::string_cache::JavaStringCacheColumn::new)
            })
            .collect();
        let json_columns: Vec<_> = (0..num_agg)
            .map(|i| {
                json_agg::is_object_merge(self.kinds[i]).then(|| {
                    (
                        StringColumn::new(batch.column(self.value_columns[i] as usize)),
                        StringColumn::new(batch.column(self.auxiliary_columns[i] as usize)),
                    )
                })
            })
            .collect();
        let list_columns: Vec<_> = (0..num_agg)
            .map(|i| {
                is_list_agg(self.kinds[i]).then(|| {
                    (
                        StringColumn::new(batch.column(self.value_columns[i] as usize)),
                        (self.auxiliary_columns[i] >= 0).then(|| {
                            StringColumn::new(batch.column(self.auxiliary_columns[i] as usize))
                        }),
                    )
                })
            })
            .collect();
        if n > 0 {
            for i in 0..num_agg {
                if matches!(
                    self.kinds[i],
                    group_aggregate_kind::LISTAGG_DISTINCT_APPEND
                        | group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
                ) && self.auxiliary_columns[i] >= 0
                    && self.argument_separators[i].is_none()
                {
                    let (_, separator) = list_columns[i].as_ref().unwrap();
                    self.argument_separators[i] =
                        separator.as_ref().unwrap().at(0).map(str::to_owned);
                }
            }
        }
        // `None` is a COUNT(*) aggregate (no argument); a present column folds/counts non-null rows.
        let cols: Vec<Option<ValueColumn>> = (0..num_agg)
            .map(|i| {
                if self.value_columns[i] < 0 {
                    return None;
                }
                let column = batch.column(self.value_columns[i] as usize);
                Some(match column.data_type() {
                    DataType::Int64 => {
                        ValueColumn::I64(column.as_any().downcast_ref().expect("int64 value"))
                    }
                    DataType::Int32 => {
                        ValueColumn::I32(column.as_any().downcast_ref().expect("int32 value"))
                    }
                    DataType::Int16 => {
                        ValueColumn::I16(column.as_any().downcast_ref().expect("int16 value"))
                    }
                    DataType::Int8 => {
                        ValueColumn::I8(column.as_any().downcast_ref().expect("int8 value"))
                    }
                    DataType::Float64 => {
                        ValueColumn::F64(column.as_any().downcast_ref().expect("float64 value"))
                    }
                    DataType::Float32 => {
                        ValueColumn::F32(column.as_any().downcast_ref().expect("float32 value"))
                    }
                    DataType::Decimal128(_, _) => ValueColumn::Decimal128(
                        column.as_any().downcast_ref().expect("decimal128 value"),
                    ),
                    _ => ValueColumn::NullOnly(column),
                })
            })
            .collect();
        let key_arrays: Vec<&ArrayRef> =
            self.key_columns.iter().map(|&i| batch.column(i)).collect();
        self.key_types = key_types(&key_arrays);
        // Arrow-row amortizes key encoding across a real bundle. For a stream of single-row physical
        // batches, preserve the cheaper direct ScalarValue path. Pin the representation until flush
        // so later physical batches in the same logical bundle probe the same state map.
        // Optional ROW transport children must not split one stock binary key into several groups.
        let key_mode = *self.key_mode.get_or_insert_with(|| {
            if self.key_timestamp_precisions.first() == Some(&i32::MIN)
                && key_arrays
                    .iter()
                    .any(|array| crate::flink_key::binary_row_payload(array.data_type()))
            {
                LocalKeyMode::FlinkBinary
            } else if n == 1 {
                LocalKeyMode::Scalar
            } else {
                LocalKeyMode::ArrowRow
            }
        });
        let scalar_key_mode = key_mode == LocalKeyMode::Scalar;
        let arrow_keys = (key_mode == LocalKeyMode::ArrowRow)
            .then(|| encode_keys(&mut self.key_converter, &key_arrays, n));
        let mut binary_keys = (key_mode == LocalKeyMode::FlinkBinary).then(|| {
            BinaryRowBatchEncoder::new(batch, &self.key_columns, &self.key_timestamp_precisions)
        });
        let mut group_hashes = (self.stock_mini_batch_order
            || !self.ordered_view_groups.is_empty()
            || self.kinds.iter().any(|&kind| list_agg::is_merge(kind)))
        .then(|| {
            let encoder = BinaryRowBatchEncoder::new(
                batch,
                &self.key_columns,
                &self.key_timestamp_precisions,
            );
            if self.stock_mini_batch_order {
                encoder.projected()
            } else {
                encoder
            }
        });
        let key_batch = self.key_batches.len();
        let mut retained_key_batch = false;
        // Distinct aggregates fold values into per-bundle multiplicities.
        // Typed column readers avoid per-row scalar materialization.
        let distinct_cols: Vec<Option<usize>> = (0..num_agg)
            .map(|i| {
                matches!(
                    self.kinds[i],
                    group_aggregate_kind::COUNT_DISTINCT
                        | group_aggregate_kind::SUM_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT
                        | group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM
                        | group_aggregate_kind::SUM_ZERO_DISTINCT
                )
                .then_some(self.value_columns[i] as usize)
            })
            .collect();
        let distinct_columns: Vec<_> = distinct_cols
            .iter()
            .map(|c| c.map(|c| DistinctColumn::new(batch.column(c))))
            .collect();
        let view_only: Vec<_> = self
            .value_types
            .iter()
            .map(|data_type| {
                !self.distinct_view_sources.is_empty()
                    && matches!(data_type, DataType::Float32 | DataType::Float64)
            })
            .collect();
        let omitted_distinct: Vec<_> = distinct_cols
            .iter()
            .enumerate()
            .map(|(i, column)| {
                view_only[i]
                    && column.is_some()
                    && !self.distinct_view_sources.contains(&(i as i64))
            })
            .collect();
        // Per aggregate, a string/timestamp MIN/MAX value column — folded as a scalar
        // into typed running state for insert-only inputs, or the Extremes multiset otherwise.
        let scalar_extreme_cols: Vec<Option<usize>> = (0..num_agg)
            .map(|i| {
                if matches!(
                    self.kinds[i],
                    group_aggregate_kind::MIN
                        | group_aggregate_kind::MAX
                        | group_aggregate_kind::MIN_APPEND
                        | group_aggregate_kind::MAX_APPEND
                ) && self.value_columns[i] >= group_aggregate_kind::SUM
                {
                    let col = self.value_columns[i] as usize;
                    let data_type = batch.column(col).data_type();
                    (matches!(
                        data_type,
                        DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Utf8View
                            | DataType::Date32
                            | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                            | DataType::Boolean
                    ) || streamfusion_bridge::timestamp::is_timestamp(data_type))
                    .then_some(col)
                } else {
                    None
                }
            })
            .collect();
        // Per aggregate, the FILTER boolean column (None = unfiltered). A row folds into aggregate i
        // only where this is TRUE — NULL or FALSE skips it, matching SQL FILTER / Flink's filterArg.
        let filter_cols: Vec<Option<&BooleanArray>> = (0..num_agg)
            .map(|i| {
                (self.filter_columns[i] >= 0).then(|| {
                    batch
                        .column(self.filter_columns[i] as usize)
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .expect("filter column must be boolean")
                })
            })
            .collect();
        let ordered_columns: Vec<_> = self
            .kinds
            .iter()
            .zip(&self.value_columns)
            .map(|(&kind, &column)| {
                (is_ordered_value(kind) && kind != group_aggregate_kind::SINGLE_VALUE_COUNT)
                    .then(|| ordered_value::OrderedValueColumn::new(batch.column(column as usize)))
            })
            .collect();
        let row_kinds = row_kind_column(batch);
        if self.stock_append_distinct
            && row_kinds.is_some_and(|kinds| (0..n).any(|row| matches!(kinds.value(row), 1 | 3)))
        {
            return Err(DataFusionError::Execution(
                "stock local DISTINCT requires append-only input".into(),
            ));
        }
        let append_only = row_kinds.is_none();
        let track = self.memory.tracking();
        for row in 0..n {
            let entry = if scalar_key_mode {
                let key = read_key(&key_arrays, row);
                if !self.scalar_states.contains_key(&key) {
                    let init = self.new_states(append_only);
                    let numeric_orders = self.new_numeric_orders();
                    if track {
                        self.memory.record(
                            (group_key_bytes(&key) * 2
                                + std::mem::size_of::<LocalGroupEntry>()
                                + numeric_order_bytes(&numeric_orders)
                                + init.iter().map(local_state_bytes).sum::<usize>())
                                as isize,
                        );
                    }
                    self.note_group_order(group_hashes.as_mut().map(|encoder| encoder.hash(row)));
                    self.order.push(LocalGroupKey::Scalar(key.clone()));
                    self.scalar_states.insert(
                        key.clone(),
                        LocalGroupEntry {
                            numeric_orders,
                            states: init,
                            key_batch,
                            key_row: row,
                        },
                    );
                }
                self.scalar_states
                    .get_mut(&key)
                    .expect("scalar key present")
            } else {
                let row_key;
                let key = if let Some(encoder) = &mut binary_keys {
                    encoder.encode(row)
                } else {
                    row_key = arrow_keys.as_ref().expect("arrow keys configured").row(row);
                    row_key.as_ref()
                };
                if !self.states.contains_key(key) {
                    let init = self.new_states(append_only);
                    let owned = ByteKey::from(key);
                    let numeric_orders = self.new_numeric_orders();
                    if track {
                        self.memory.record(
                            (byte_key_bytes(key) * 2
                                + std::mem::size_of::<LocalGroupEntry>()
                                + numeric_order_bytes(&numeric_orders)
                                + init.iter().map(local_state_bytes).sum::<usize>())
                                as isize,
                        );
                    }
                    self.note_group_order(group_hashes.as_mut().map(|encoder| encoder.hash(row)));
                    self.order.push(LocalGroupKey::Byte(owned.clone()));
                    self.states.insert(
                        owned,
                        LocalGroupEntry {
                            numeric_orders,
                            states: init,
                            key_batch,
                            key_row: row,
                        },
                    );
                    retained_key_batch = true;
                }
                self.states.get_mut(key).expect("byte key present")
            };
            // RowKind: 0 +I, 1 -U, 2 +U, 3 -D (absent column ⇒ INSERT). UB/delete retract; I/UA add.
            let retract = row_kinds.map_or(false, |kinds| matches!(kinds.value(row), 1 | 3));
            let mut delta = 0isize;
            if track {
                delta -= local_entry_state_bytes(entry) as isize;
            }
            for i in 0..num_agg {
                if omitted_distinct[i] {
                    continue;
                }
                if let Some(filter) = filter_cols[i] {
                    if filter.is_null(row) || !filter.value(row) {
                        continue;
                    }
                }
                if retract
                    && matches!(
                        self.kinds[i],
                        group_aggregate_kind::MIN_APPEND | group_aggregate_kind::MAX_APPEND
                    )
                {
                    continue;
                }
                if self.retracting_extremes[i] {
                    let values = batch.column(self.value_columns[i] as usize);
                    if !values.is_null(row) {
                        let value = ScalarValue::try_from_array(values, row)?;
                        let GroupAggState::Mapped(state) = &mut entry.states[i] else {
                            unreachable!("mapped local extreme")
                        };
                        state.update(value, retract);
                    }
                    continue;
                }
                if let GroupAggState::Json(json) = &mut entry.states[i] {
                    let (value, key) = json_columns[i].as_ref().expect("local JSON object columns");
                    json.update_local(key.at(row), value.at(row), retract)?;
                    continue;
                }
                if let GroupAggState::List(list) = &mut entry.states[i] {
                    let (values, separators) = list_columns[i].as_ref().expect("LISTAGG columns");
                    let separator = separators
                        .as_ref()
                        .map_or(Some(","), |column| column.at(row))
                        .expect("validated LISTAGG separator");
                    if matches!(
                        self.kinds[i],
                        group_aggregate_kind::LISTAGG_DISTINCT_APPEND
                            | group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
                    ) {
                        list.update_local_retract(values.at(row), separator, retract);
                    } else if list_agg::is_merge(self.kinds[i]) {
                        list.update(values.at(row), separator, retract);
                    } else {
                        list.update_local(values.at(row), separator);
                    }
                    continue;
                }
                if let GroupAggState::Ordered(ordered) = &mut entry.states[i] {
                    let value = if self.kinds[i] == group_aggregate_kind::SINGLE_VALUE_COUNT {
                        ScalarValue::Null
                    } else {
                        ordered_columns[i]
                            .as_ref()
                            .expect("ordered value column")
                            .value(row)?
                    };
                    ordered.update(value, retract)?;
                    continue;
                }
                if let Some(col_idx) = scalar_extreme_cols[i] {
                    let column = batch.column(col_idx);
                    if !column.is_null(row) {
                        if matches!(entry.states[i], GroupAggState::Running { .. }) {
                            assert!(!retract, "running local extrema require insert-only input");
                            entry.states[i].accumulate_typed_extreme(
                                column,
                                row,
                                string_caches[i].as_ref().and_then(|cache| cache.value(row)),
                            );
                            continue;
                        }
                        let scalar = ScalarValue::try_from_array(column, row)
                            .expect("non-numeric extreme scalar");
                        if retract {
                            entry.states[i].retract_extreme(scalar);
                        } else {
                            entry.states[i].accumulate_extreme(scalar);
                        }
                    }
                    continue;
                }
                if let Some(column) = &distinct_columns[i] {
                    if self.stock_append_distinct {
                        column.update_stock(&mut entry.states[i], row, false, true);
                    } else if view_only[i] {
                        // The global re-accumulates from the shared view, never these partials.
                        column.merge_delta(
                            &mut entry.states[i],
                            row,
                            if retract { -1 } else { 1 },
                            false,
                        );
                    } else {
                        column.merge_delta(
                            &mut entry.states[i],
                            row,
                            if retract { -1 } else { 1 },
                            true,
                        );
                    }
                    continue;
                }
                match &cols[i] {
                    None => {
                        if retract {
                            entry.states[i].retract(Num::I64(0));
                        } else {
                            entry.states[i].accumulate(Num::I64(0));
                        }
                    }
                    Some(column) => {
                        if let Some(num) = column.at(row) {
                            if retract {
                                entry.states[i].retract(num);
                            } else {
                                entry.states[i].accumulate(num);
                            }
                        }
                    }
                }
            }
            if let Some(orders) = &mut entry.numeric_orders {
                for (order, sources) in orders.iter_mut().zip(&self.ordered_view_groups) {
                    let column = batch.column(self.value_columns[sources[0]] as usize);
                    if let Some(&source) = sources
                        .iter()
                        .find(|&&source| self.auxiliary_columns[source] >= 0)
                    {
                        let (_, separator) =
                            list_columns[source].as_ref().expect("LISTAGG arguments");
                        order.set_string_separator(separator.as_ref().unwrap().at(row));
                    }
                    let value = ScalarValue::try_from_array(column, row)?;
                    let mut touched = false;
                    for &source in sources {
                        if filter_cols[source]
                            .is_some_and(|filter| filter.is_null(row) || !filter.value(row))
                        {
                            continue;
                        }
                        touched = true;
                        if value.is_null() {
                            if !self.stock_append_distinct || order.null_count(source) == 0 {
                                order.add_null_count(source, if retract { -1 } else { 1 });
                            }
                        }
                    }
                    if !touched {
                        continue;
                    }
                    let present = if value.is_null() {
                        order.has_null_membership()
                    } else {
                        sources
                            .iter()
                            .any(|&source| entry.states[source].distinct_count(&value) != 0)
                    };
                    if present {
                        order.insert(&value);
                    } else {
                        order.remove(&value);
                    }
                }
            }
            if track {
                delta += local_entry_state_bytes(entry) as isize;
                self.memory.record(delta);
            }
        }
        if retained_key_batch && !scalar_key_mode {
            self.key_batches.push(batch.clone());
        }
        match self.memory.account() {
            Err(_) if self.cached_bytes() > 0 => {
                self.discard_cached_states();
                self.memory.account()
            }
            result => result,
        }
    }

    /// Emits the buffered partials (`[key0.., partial0.., distinct-view0..]`) and clears entries.
    /// Key types are retained so an empty flush still carries the right schema. Each distinct view column carries its bundle set's (value, count) entries as a
    /// list of structs — the wire form of Flink's serialized MapView partial — for the global to
    /// merge with multiplicities.
    #[cfg(test)]
    pub(crate) fn flush(&mut self) -> RecordBatch {
        self.try_flush().expect("local aggregate flush")
    }

    pub(crate) fn try_flush(&mut self) -> Result<RecordBatch, DataFusionError> {
        if let Some(single) = &mut self.single {
            return single.flush(&self.kinds, &self.result_types, &mut self.memory);
        }
        if !self.cached_states.is_empty() {
            self.discard_cached_states();
            self.memory.account_shrink();
        }
        let mut temporary = self.memory.temporary_reservation();
        if let Some(reservation) = temporary
            .as_mut()
            .filter(|_| !self.ordered_view_groups.is_empty())
        {
            let mut entries = 0usize;
            let mut copy_peak = 0usize;
            for entry in self.states.values().chain(self.scalar_states.values()) {
                if let Some(orders) = &entry.numeric_orders {
                    for (order, sources) in orders.iter().zip(&self.ordered_view_groups) {
                        entries += order.len() * sources.len();
                        // One copied order at a time: node growth, old/new bucket arrays and
                        // resize partition vectors fit within four retained order footprints.
                        copy_peak = copy_peak.max(order.bytes() * 4);
                    }
                }
            }
            if copy_peak > 0 {
                // Bound geometric vector growth plus simultaneous scalar and Arrow output.
                let output = entries * 4 * (std::mem::size_of::<ScalarValue>() + 32)
                    + (self.order.len() + 1) * self.distinct_view_sources.len() * 8;
                reservation.try_grow(
                    copy_peak + output + self.order.len() * std::mem::size_of::<usize>(),
                )?;
            }
        }
        let mut order = std::mem::take(&mut self.order);
        if let Some(group_order) = &mut self.group_order {
            let mut destinations = vec![0; order.len()];
            for (destination, source) in group_order.iter().enumerate() {
                destinations[source] = destination;
            }
            for position in 0..order.len() {
                while destinations[position] != position {
                    let other = destinations[position];
                    order.swap(position, other);
                    destinations.swap(position, other);
                }
            }
            group_order.clear();
        }
        let states = std::mem::take(&mut self.states);
        let scalar_states = std::mem::take(&mut self.scalar_states);
        let key_batches = std::mem::take(&mut self.key_batches);
        let scalar_key_mode = self.key_mode.take() == Some(LocalKeyMode::Scalar);
        let mut fields = key_fields(&self.key_types);
        let mut columns: Vec<ArrayRef> = if scalar_key_mode {
            let keys: Vec<GroupKey> = order
                .iter()
                .map(|key| match key {
                    LocalGroupKey::Scalar(key) => key.clone(),
                    LocalGroupKey::Byte(_) => unreachable!("scalar bundle contains byte key"),
                })
                .collect();
            key_columns(&keys, &self.key_types)
        } else if order.is_empty() {
            self.key_types.iter().map(new_empty_array).collect()
        } else {
            let mut columns = Vec::with_capacity(
                self.key_columns.len() + self.result_types.len() + self.distinct_view_sources.len(),
            );
            for &column in &self.key_columns {
                let data: Vec<_> = key_batches
                    .iter()
                    .map(|batch| batch.column(column).to_data())
                    .collect();
                let refs: Vec<_> = data.iter().collect();
                let mut gathered = MutableArrayData::new(refs, false, order.len());
                for key in &order {
                    let entry = match key {
                        LocalGroupKey::Byte(key) => &states[key],
                        LocalGroupKey::Scalar(_) => unreachable!("byte bundle contains scalar key"),
                    };
                    gathered.extend(entry.key_batch, entry.key_row, entry.key_row + 1);
                }
                columns.push(make_array(gathered.freeze()));
            }
            columns
        };
        let mut string_slots = Vec::new();
        let mut string_outputs = Vec::new();
        for (i, rt) in self.result_types.iter().enumerate() {
            if list_agg::is_merge(self.kinds[i])
                || self.kinds[i] == group_aggregate_kind::LISTAGG_DISTINCT_RETRACT
            {
                let partials = list_agg::partials(order.iter().map(|key| {
                    let entry = match key {
                        LocalGroupKey::Byte(key) => &states[key],
                        LocalGroupKey::Scalar(key) => &scalar_states[key],
                    };
                    let GroupAggState::List(state) = &entry.states[i] else {
                        unreachable!()
                    };
                    state
                }));
                fields.push(Field::new(
                    format!("partial{i}"),
                    partials.data_type().clone(),
                    false,
                ));
                columns.push(partials);
                continue;
            }

            if json_agg::is_object_merge(self.kinds[i]) {
                let partials = json_agg::object_partials(order.iter().map(|key| {
                    let entry = match key {
                        LocalGroupKey::Byte(key) => &states[key],
                        LocalGroupKey::Scalar(key) => &scalar_states[key],
                    };
                    let GroupAggState::Json(state) = &entry.states[i] else {
                        unreachable!()
                    };
                    state.as_ref()
                }));
                fields.push(Field::new(
                    format!("partial{i}"),
                    partials.data_type().clone(),
                    false,
                ));
                columns.push(partials);
                continue;
            }

            if is_list_agg(self.kinds[i]) {
                let separators = order
                    .iter()
                    .map(|key| {
                        let entry = match key {
                            LocalGroupKey::Byte(key) => &states[key],
                            LocalGroupKey::Scalar(key) => &scalar_states[key],
                        };
                        let GroupAggState::List(list) = &entry.states[i] else {
                            unreachable!()
                        };
                        list.separator()
                    })
                    .collect();
                fields.push(Field::new(
                    format!("partial{i}_separator"),
                    DataType::Utf8,
                    true,
                ));
                columns.push(scalars_to_array(separators, &DataType::Utf8));
            }
            if matches!(
                self.kinds[i],
                group_aggregate_kind::MIN_APPEND | group_aggregate_kind::MAX_APPEND
            ) && *rt == DataType::Utf8
            {
                string_slots.push(columns.len() - self.key_types.len());
                string_outputs.push(
                    order
                        .iter()
                        .map(|key| match key {
                            LocalGroupKey::Byte(key) => states[key].states[i].string_cache(),
                            LocalGroupKey::Scalar(key) => {
                                scalar_states[key].states[i].string_cache()
                            }
                        })
                        .collect::<Vec<_>>(),
                );
            }
            let scalars: Vec<ScalarValue> = order
                .iter()
                .map(|key| {
                    let state = match key {
                        LocalGroupKey::Byte(key) => &states[key].states[i],
                        LocalGroupKey::Scalar(key) => &scalar_states[key].states[i],
                    };
                    if matches!(self.kinds[i], RETRACTING_DECIMAL_SUM | RAW_SUM_PARTIAL) {
                        let GroupAggState::Running { agg, .. } = state else {
                            unreachable!("local sum partial")
                        };
                        agg.emit()
                    } else if self.retracting_extremes[i] {
                        let GroupAggState::Mapped(state) = state else {
                            unreachable!("local extreme partial")
                        };
                        state.selected(rt)
                    } else {
                        state.emit(rt)
                    }
                })
                .collect();
            fields.push(Field::new(format!("partial{i}"), rt.clone(), true));
            columns.push(scalars_to_array(scalars, rt));
            if self.retracting_extremes[i] {
                let mut offsets = vec![0i32];
                let mut values = ScalarValues::new(&self.value_types[i]);
                let mut multiplicities = Vec::new();
                let mut sizes = Vec::with_capacity(order.len());
                for key in &order {
                    let entry = match key {
                        LocalGroupKey::Byte(key) => &states[key],
                        LocalGroupKey::Scalar(key) => &scalar_states[key],
                    };
                    let GroupAggState::Mapped(state) = &entry.states[i] else {
                        unreachable!("retractable local extreme state")
                    };
                    sizes.push(state.map_size);
                    for (value, &count) in &state.counts {
                        if count != 0 {
                            values.push(value.scalar(&self.value_types[i]));
                            multiplicities.push(count);
                        }
                    }
                    offsets.push(multiplicities.len() as i32);
                }
                let selected = columns.pop().expect("selected extreme partial");
                fields.pop();
                let sizes: ArrayRef = Arc::new(Int64Array::from(sizes));
                let entries = arrow::array::StructArray::new(
                    distinct_entry_fields(&self.value_types[i]),
                    vec![values.finish(), Arc::new(Int64Array::from(multiplicities))],
                    None,
                );
                let map = arrow::array::ListArray::new(
                    Arc::new(Field::new("item", entries.data_type().clone(), false)),
                    arrow::buffer::OffsetBuffer::new(offsets.into()),
                    Arc::new(entries),
                    None,
                );
                let accumulator = arrow::array::StructArray::new(
                    vec![
                        Arc::new(Field::new(
                            if self.kinds[i] == group_aggregate_kind::MIN_MAPPED_PARTIAL {
                                "min"
                            } else {
                                "max"
                            },
                            rt.clone(),
                            true,
                        )),
                        Arc::new(Field::new("mapSize", DataType::Int64, false)),
                        Arc::new(Field::new("map", map.data_type().clone(), false)),
                    ]
                    .into(),
                    vec![selected, sizes, Arc::new(map)],
                    None,
                );
                fields.push(Field::new(
                    format!("partial{i}"),
                    accumulator.data_type().clone(),
                    false,
                ));
                columns.push(Arc::new(accumulator));
            }
        }
        for (v, &source) in self.distinct_view_sources.iter().enumerate() {
            let source = source as usize;
            let value_type = &self.value_types[source];
            let mut offsets: Vec<i32> = Vec::with_capacity(order.len() + 1);
            offsets.push(0);
            let mut values = ScalarValues::new(value_type);
            let mut counts: Vec<i64> = Vec::new();
            for key in &order {
                let entry = match key {
                    LocalGroupKey::Byte(key) => &states[key],
                    LocalGroupKey::Scalar(key) => &scalar_states[key],
                };
                if let Some(group) = self
                    .ordered_view_groups
                    .iter()
                    .position(|sources| sources.contains(&source))
                {
                    let original = &entry.numeric_orders.as_ref().unwrap()[group];
                    let copied = original.copy_if_reordered();
                    let transported = copied.as_ref().unwrap_or(original);
                    for value in transported.iter() {
                        counts.push(if value.is_null() {
                            original.null_count(source)
                        } else {
                            entry.states[source].distinct_count(&value)
                        });
                        values.push(value);
                    }
                } else {
                    let set = match &entry.states[source] {
                        GroupAggState::Distinct { set, .. } => set,
                        GroupAggState::DistinctRunning { counts, .. } => counts,
                        _ => unreachable!("distinct view state"),
                    };
                    values.append(set, &mut counts);
                }
                offsets.push(counts.len() as i32);
            }
            let values = values.finish();
            let entries = arrow::array::StructArray::new(
                distinct_entry_fields(value_type),
                vec![values, Arc::new(Int64Array::from(counts))],
                None,
            );
            let list = arrow::array::ListArray::new(
                Arc::new(Field::new("item", entries.data_type().clone(), false)),
                arrow::buffer::OffsetBuffer::new(offsets.into()),
                Arc::new(entries),
                None,
            );
            let arguments = if self.auxiliary_columns[source] >= 0 {
                format!(
                    "{},{}",
                    self.value_columns[source], self.auxiliary_columns[source]
                )
            } else {
                self.value_columns[source].to_string()
            };
            let mut metadata =
                std::collections::HashMap::from([(DISTINCT_VIEW_SOURCE.to_owned(), arguments)]);
            if let Some(separator) = &self.argument_separators[source] {
                metadata.insert(DISTINCT_VIEW_SEPARATOR.to_owned(), separator.clone());
            }
            fields.push(
                Field::new(format!("distinct{v}"), list.data_type().clone(), false)
                    .with_metadata(metadata),
            );
            columns.push(Arc::new(list));
        }
        append_group_string_caches(
            &mut fields,
            &mut columns,
            self.key_columns.len(),
            &string_slots,
            string_outputs,
        );
        // A keyless local aggregate may legitimately have no physical columns (for example a
        // count-only partial represented entirely by the downstream record-count contract). Arrow
        // cannot infer its row count from an empty column list, so preserve the number of groups
        // explicitly instead of rejecting the batch.
        let output = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(order.len())),
        )
        .expect("failed to build local group-by partial batch");
        for entry in states.into_values().chain(scalar_states.into_values()) {
            self.recycle_states(entry.states);
        }
        drop((key_batches, order));
        self.memory
            .set(self.group_order.as_ref().map_or(0, JavaMapOrder::bytes) + self.cached_bytes());
        self.memory.account_shrink();
        Ok(output)
    }
}

state_bytes_getter!(
    Java_tech_streamfusion_Native_groupAggregatorStateBytes,
    GroupAggregator
);

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_groupAggregatorStagingBytes<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &*(handle as *const GroupAggregator) };
        aggregator.staging_bytes() as jlong
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_groupAggregatorStagedKeys<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &*(handle as *const GroupAggregator) };
        aggregator.staged_keys() as jlong
    })
}

state_bytes_getter!(
    Java_tech_streamfusion_Native_localGroupAggregatorStateBytes,
    LocalGroupAggregator
);

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_localGroupAggregatorStagedKeys<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &*(handle as *const LocalGroupAggregator) };
        aggregator
            .single
            .as_ref()
            .map_or(aggregator.order.len(), |single| single.len()) as jlong
    })
}

/// Creates a buffering local two-phase GROUP BY pre-aggregate and returns an opaque handle. It
/// accumulates across batches in memory until flushed; the buffer is transient (drained before each
/// checkpoint on the JVM side), so there is no snapshot/restore.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createLocalGroupAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    aggregate_kinds: JIntArray<'local>,
    value_types: JIntArray<'local>,
    value_columns: JIntArray<'local>,
    filter_columns: JIntArray<'local>,
    key_columns: JIntArray<'local>,
    distinct_view_sources: JIntArray<'local>,
    key_timestamp_precisions: JIntArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let value_columns = read_int_array(&env, &value_columns);
        let filter_columns = read_int_array(&env, &filter_columns);
        let key_cols = read_columns(&env, &key_columns);
        let view_sources = read_int_array(&env, &distinct_view_sources);
        let aggregator = LocalGroupAggregator::new(
            kinds,
            value_types,
            value_columns,
            filter_columns,
            key_cols,
            view_sources,
        )
        .with_key_timestamp_precisions(read_i32_array(&env, &key_timestamp_precisions))
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_configureLocalGroupAggregateArguments<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    auxiliary_columns: JIntArray<'local>,
) {
    crate::bridge::jni_guard(env, move |env| {
        let aggregator = unsafe { &mut *(handle as *mut LocalGroupAggregator) };
        let columns = read_int_array(&env, &auxiliary_columns);
        aggregator.configure_arguments(columns);
    });
}

fn throw_group_update_error(env: &mut JNIEnv, error: DataFusionError) {
    if let DataFusionError::External(error) = &error {
        if let Some(error) = error.downcast_ref::<crate::bridge::FlinkException>() {
            std::panic::resume_unwind(Box::new(error.clone()));
        }
        if let Some(error) = error.downcast_ref::<JsonAggregateError>() {
            if let Ok(message) = env.new_string(error.to_string()) {
                let _ = env.call_static_method(
                    "tech/streamfusion/compat/TableErrors",
                    error.method(),
                    "(Ljava/lang/String;)V",
                    &[jni::objects::JValue::Object(&message)],
                );
            }
            return;
        }
    }
    match error {
        DataFusionError::Execution(message) => {
            if let Ok(message) = env.new_string(message) {
                let _ = env.call_static_method(
                    "tech/streamfusion/compat/TableErrors",
                    "fail",
                    "(Ljava/lang/String;)V",
                    &[jni::objects::JValue::Object(&message)],
                );
            }
        }
        other => throw_memory_limit(env, &other.to_string()),
    }
}

/// Folds an Arrow batch the JVM exported into the buffered per-key accumulators; emits nothing.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_updateLocalGroupAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut LocalGroupAggregator) };
        // The batch must drop before a throw: its release callback upcalls into the JVM, which would
        // clear the pending exception (see updateTumblingAggregator).
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.update(&batch)
        };
        if let Err(e) = result {
            throw_group_update_error(&mut env, e);
        }
    })
}

/// Emits the buffered partials (one row per key) and clears the buffer.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushLocalGroupAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut LocalGroupAggregator) };
        match aggregator.try_flush() {
            Ok(result) => export_record_batch(result, out_array_address, out_schema_address),
            Err(error) => throw_group_update_error(&mut env, error),
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeLocalGroupAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<LocalGroupAggregator>(handle));
    })
}

/// Creates a non-windowed `GROUP BY` aggregator and returns an opaque handle. The aggregate kinds
/// and per-aggregate value-type codes are positional; `generate_update_before` is the host's
/// per-node changelog flag. Grouping keys travel as `key0..` columns on each input batch.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createGroupAggregatorWithTtlEmission<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    aggregate_kinds: JIntArray<'local>,
    value_types: JIntArray<'local>,
    value_columns: JIntArray<'local>,
    key_columns: JIntArray<'local>,
    key_timestamp_precisions: JIntArray<'local>,
    filter_columns: JIntArray<'local>,
    count_columns: JIntArray<'local>,
    distinct_view_columns: JIntArray<'local>,
    record_count_column: jint,
    generate_update_before: jboolean,
    mini_batch: jboolean,
    state_ttl_millis: jlong,
    memory_budget_bytes: jlong,
    emit_unchanged_with_ttl: jboolean,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let value_columns = read_int_array(&env, &value_columns);
        let filter_columns = read_int_array(&env, &filter_columns);
        let count_columns = read_int_array(&env, &count_columns);
        let distinct_view_columns = read_int_array(&env, &distinct_view_columns);
        let key_columns = read_columns(&env, &key_columns);
        let key_timestamp_precisions = read_i32_array(&env, &key_timestamp_precisions);
        let mut aggregator = GroupAggregator::new(
            kinds,
            value_types,
            value_columns,
            key_columns,
            generate_update_before != 0,
        )
        .with_key_timestamp_precisions(key_timestamp_precisions)
        .with_filter_columns(filter_columns)
        .with_count_columns(count_columns)
        .with_distinct_view_columns(distinct_view_columns)
        .with_record_count_column(record_count_column as i64)
        .with_state_ttl(state_ttl_millis)
        .with_ttl_emission(emit_unchanged_with_ttl != 0);
        if mini_batch != 0 {
            aggregator = aggregator.with_mini_batch();
        }
        let aggregator = aggregator.with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

/// Folds an input batch into per-key state and exports the changelog rows it produces (the row kinds
/// ride the `$row_kind$` column of the result).
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_updateGroupAggregator<'local>(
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
        let aggregator = unsafe { &mut *(handle as *mut GroupAggregator) };
        // See updateTumblingAggregator: the batch's JVM release upcall must precede any throw.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.update(&batch, now_millis)
        };
        match result {
            Ok(out) => export_record_batch(out, out_array_address, out_schema_address),
            Err(e) => throw_group_update_error(&mut env, e),
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushGroupAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    now_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut GroupAggregator) };
        match aggregator.flush_mini_batch_at(now_millis) {
            Ok(out) => export_record_batch(out, out_array_address, out_schema_address),
            Err(error) => throw_group_update_error(&mut env, error),
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_captureGroupAggregatorSnapshot<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    max_parallelism: jint,
) -> jlong {
    crate::bridge::jni_guard(env, move |_| {
        let aggregator = unsafe { &*(handle as *const GroupAggregator) };
        aggregator
            .capture_snapshot(max_parallelism as usize)
            .map_or(0, crate::state::heap_checkpoint::into_handle)
    })
}

/// Lists the non-empty Flink key groups represented by this group aggregator's current state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_snapshotGroupAggregatorPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    max_parallelism: jint,
    timestamp_precisions: JIntArray<'local>,
) -> jni::sys::jobjectArray {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut GroupAggregator) };
        let precisions = read_i32_array(&env, &timestamp_precisions);
        keyed_state_partition_array(
            &mut env,
            aggregator.snapshot_partitions(max_parallelism as usize, &precisions),
            "group-aggregate",
        )
    })
}

/// Rebuilds a `GROUP BY` aggregator from all raw keyed-state partitions assigned to this subtask.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreGroupAggregatorPartitionsWithTtlEmission<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    aggregate_kinds: JIntArray<'local>,
    value_types: JIntArray<'local>,
    value_columns: JIntArray<'local>,
    key_columns: JIntArray<'local>,
    key_timestamp_precisions: JIntArray<'local>,
    filter_columns: JIntArray<'local>,
    count_columns: JIntArray<'local>,
    distinct_view_columns: JIntArray<'local>,
    record_count_column: jint,
    generate_update_before: jboolean,
    mini_batch: jboolean,
    state_ttl_millis: jlong,
    now_millis: jlong,
    snapshots: JObjectArray<'local>,
    memory_budget_bytes: jlong,
    emit_unchanged_with_ttl: jboolean,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let value_columns = read_int_array(&env, &value_columns);
        let filter_columns = read_int_array(&env, &filter_columns);
        let count_columns = read_int_array(&env, &count_columns);
        let distinct_view_columns = read_int_array(&env, &distinct_view_columns);
        let key_columns = read_columns(&env, &key_columns);
        let key_timestamp_precisions = read_i32_array(&env, &key_timestamp_precisions);
        let count = env
            .get_array_length(&snapshots)
            .expect("read raw group partition count");
        let mut restored = Vec::with_capacity(count as usize);
        for index in 0..count {
            let object = env
                .get_object_array_element(&snapshots, index)
                .expect("read raw group partition");
            let bytes = JByteArray::from(object);
            restored.push(
                env.convert_byte_array(&bytes)
                    .expect("read raw group partition bytes"),
            );
        }
        let mut aggregator = GroupAggregator::new(
            kinds,
            value_types,
            value_columns,
            key_columns,
            generate_update_before != 0,
        )
        .with_key_timestamp_precisions(key_timestamp_precisions)
        .with_filter_columns(filter_columns)
        .with_count_columns(count_columns)
        .with_distinct_view_columns(distinct_view_columns)
        .with_record_count_column(record_count_column as i64)
        .with_state_ttl(state_ttl_millis)
        .with_ttl_emission(emit_unchanged_with_ttl != 0);
        if mini_batch != 0 {
            aggregator = aggregator.with_mini_batch();
        }
        for bytes in restored {
            aggregator.load_snapshot(&bytes, now_millis);
        }
        let aggregator = aggregator.with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

/// Releases the `GROUP BY` aggregator and its native state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeGroupAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<GroupAggregator>(handle));
    })
}

#[cfg(test)]
mod byte_key_tests {
    use super::*;
    use arrow::array::BinaryArray;

    fn batch(values: Vec<Option<&[u8]>>) -> RecordBatch {
        let key = Field::new("source_key", DataType::Binary, true)
            .with_metadata([("streamfusion.logical_string".into(), "1".into())].into());
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![key])),
            vec![Arc::new(BinaryArray::from(values))],
        )
        .unwrap()
    }

    #[test]
    fn byte_backed_group_keys_keep_their_bytes_and_counts_after_restore() {
        let counts = group_aggregate_kind::COUNT;
        for mini_batch in [false, true] {
            let input = batch(vec![Some(&[0xff]), Some(&[0xfe]), None, Some(&[0xff])]);
            let mut aggregate =
                GroupAggregator::new(vec![counts], vec![0], vec![-1], vec![0], false);
            if mini_batch {
                aggregate = aggregate.with_mini_batch();
            }
            aggregate.update(&input, 0).unwrap();
            if mini_batch {
                aggregate.flush_mini_batch().unwrap();
            }
            let snapshot = aggregate.snapshot();
            let mut restored = GroupAggregator::restore(
                vec![counts],
                vec![0],
                vec![-1],
                vec![0],
                false,
                &snapshot,
                0,
            );
            if mini_batch {
                restored = restored.with_mini_batch();
            }

            let mut output = restored.update(&input.slice(0, 3), 1).unwrap();
            if mini_batch {
                output = restored.flush_mini_batch().unwrap();
            }
            assert_eq!(
                output.schema_ref().field(0).metadata()["streamfusion.logical_string"],
                "1",
            );
            let keys = output
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            let counts = output
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(
                keys.iter()
                    .zip(counts.values().iter().copied())
                    .collect::<std::collections::HashMap<_, _>>(),
                [(Some(&[0xff][..]), 3), (Some(&[0xfe][..]), 2), (None, 2)].into(),
            );
        }
    }
}

#[cfg(test)]
mod zero_sum_tests {
    use super::*;
    use arrow::array::Decimal128Array;

    fn decimal_batch(values: Vec<Option<i128>>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "v",
                DataType::Decimal128(38, 0),
                true,
            )])),
            vec![Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            )],
        )
        .unwrap()
    }

    #[test]
    fn all_null_zero_sum_and_decimal_overflow_survive_snapshots() {
        let mut agg = GroupAggregator::new(vec![22], vec![5800], vec![0], vec![], true);
        let out = agg.update(&decimal_batch(vec![None]), 0).unwrap();
        assert_eq!(
            ScalarValue::try_from_array(out.column(0), 0).unwrap(),
            ScalarValue::Decimal128(Some(0), 38, 0)
        );
        let snapshot = agg.snapshot();
        let mut restored =
            GroupAggregator::restore(vec![22], vec![5800], vec![0], vec![], true, &snapshot, 0);
        let max = 10_i128.pow(38) - 1;
        let out = restored
            .update(&decimal_batch(vec![Some(max), Some(1), Some(-1)]), 0)
            .unwrap();
        assert!(
            out.column(0).is_null(out.num_rows() - 1),
            "SUM0 overflow must latch"
        );
        let snapshot = restored.snapshot();
        let mut restored =
            GroupAggregator::restore(vec![22], vec![5800], vec![0], vec![], true, &snapshot, 0);
        let out = restored.update(&decimal_batch(vec![Some(1)]), 0).unwrap();
        assert_eq!(
            out.num_rows(),
            0,
            "unchanged overflowed result suppresses updates"
        );
    }

    #[test]
    fn overflowed_partial_is_not_treated_as_a_null_input() {
        for kind in [22, 23] {
            let mut agg = GroupAggregator::new(vec![kind], vec![5800], vec![0], vec![], true);
            let out = agg.update(&decimal_batch(vec![None]), 0).unwrap();
            assert_eq!(out.column(0).is_null(0), kind == 23);
        }
    }

    #[test]
    fn floating_zero_sum_snapshots_keep_rounded_state_and_zero_for_null_groups() {
        for code in [6, 1] {
            let batch = |values: Vec<Option<f64>>, retract: bool| {
                let values: ArrayRef = if code == 6 {
                    Arc::new(arrow::array::Float32Array::from_iter(
                        values.into_iter().map(|value| value.map(|v| v as f32)),
                    ))
                } else {
                    Arc::new(arrow::array::Float64Array::from(values))
                };
                let mut columns = vec![("v", values.clone())];
                if retract {
                    columns.push((
                        ROW_KIND_COLUMN,
                        Arc::new(Int8Array::from_value(3, values.len())),
                    ));
                }
                RecordBatch::try_from_iter(columns).unwrap()
            };
            let last = |output: &RecordBatch| {
                ScalarValue::try_from_array(output.column(0), output.num_rows() - 1).unwrap()
            };
            let zero = if code == 6 {
                ScalarValue::Float32(Some(0.0))
            } else {
                ScalarValue::Float64(Some(0.0))
            };
            let mut agg = GroupAggregator::new(vec![22], vec![code], vec![0], vec![], true);
            assert_eq!(
                last(&agg.update(&batch(vec![None], false), 0).unwrap()),
                zero
            );
            let high = if code == 6 {
                16_777_216.0
            } else {
                9_007_199_254_740_992.0
            };
            agg.update(&batch(vec![Some(high), Some(1.0)], false), 0)
                .unwrap();
            let snapshot = agg.snapshot();
            let mut restored =
                GroupAggregator::restore(vec![22], vec![code], vec![0], vec![], true, &snapshot, 0);
            assert_eq!(
                last(
                    &restored
                        .update(&batch(vec![Some(-high)], false), 0)
                        .unwrap()
                ),
                zero
            );
            let snapshot = restored.snapshot();
            let mut restored =
                GroupAggregator::restore(vec![22], vec![code], vec![0], vec![], true, &snapshot, 0);
            let expected = if code == 6 {
                ScalarValue::Float32(Some(-1.0))
            } else {
                ScalarValue::Float64(Some(-1.0))
            };
            assert_eq!(
                last(&restored.update(&batch(vec![Some(1.0)], true), 0).unwrap()),
                expected
            );
        }
    }

    #[test]
    fn zero_sum_integer_widths_wrap_and_restore_without_a_live_count() {
        for (data_type, max, one) in [
            (DataType::Int8, Num::I8(i8::MAX), Num::I8(1)),
            (DataType::Int16, Num::I16(i16::MAX), Num::I16(1)),
            (DataType::Int32, Num::I32(i32::MAX), Num::I32(1)),
            (DataType::Int64, Num::I64(i64::MAX), Num::I64(1)),
        ] {
            let mut agg = RunningAgg::new(22, &data_type);
            assert!(!emit_running(&agg, 0, &data_type).is_null());
            agg.fold(max);
            agg.fold(one);
            let snapshot = agg.emit();
            let mut restored = RunningAgg::new(22, &data_type);
            restored.restore_value(&snapshot);
            assert_eq!(emit_running(&restored, 0, &data_type), snapshot);
            restored.retract(one);
            assert_eq!(restored.emit().data_type(), data_type);
        }
    }
}

#[cfg(all(test, feature = "rocksdb-state"))]
mod rocks_codec_tests {
    use super::*;
    use crate::state::RocksStateCodec;

    fn group(records: i64, aggs: Vec<GroupAggState>) -> GroupKeyState {
        GroupKeyState {
            accumulator_present: true,
            aggs,
            records,
            last_output: None,
            last_output_bytes: 0,
            last_write_ms: 0,
            distinct_retention: None,
        }
    }

    fn check_columns(codec: &GroupStateCodec, states: &[GroupKeyState], expected: Vec<ArrayRef>) {
        let refs: Vec<_> = states.iter().collect();
        let mut converter = RowConverter::new(
            codec
                .value_fields()
                .into_iter()
                .map(|(_, ty)| SortField::new(ty))
                .collect(),
        )
        .unwrap();
        // These columns describe the existing persisted schema independently of the new codec.
        let legacy_rows = converter.convert_columns(&expected).unwrap();
        let actual_rows = converter
            .convert_columns(&codec.encode_columns(&refs))
            .unwrap();
        assert_eq!(actual_rows.num_rows(), legacy_rows.num_rows());
        for (actual, expected) in actual_rows.iter().zip(legacy_rows.iter()) {
            assert_eq!(actual.data(), expected.data());
        }
        let columns = converter.convert_rows(legacy_rows.iter()).unwrap();
        for (row, original) in states.iter().enumerate() {
            let restored = codec.decode_row(&columns, row).unwrap();
            assert_eq!(restored.records, original.records);
            assert_eq!(restored.aggs.len(), original.aggs.len());
            for (i, (restored, original)) in restored.aggs.iter().zip(&original.aggs).enumerate() {
                assert_eq!(restored.persisted_count(), original.persisted_count());
                assert_eq!(
                    restored.persisted_scalar(&codec.state_types[i]),
                    original.persisted_scalar(&codec.state_types[i]),
                );
            }
        }
        assert_eq!(codec.encode_columns(&[]).len(), expected.len());
        assert!(codec
            .encode_columns(&[])
            .iter()
            .all(|column| column.is_empty()));
    }

    #[test]
    fn numeric_columns_preserve_legacy_rows_and_nulls() {
        let cases = [
            (
                DataType::Int8,
                vec![ScalarValue::Int8(Some(i8::MIN)), ScalarValue::Int8(None)],
            ),
            (
                DataType::Int16,
                vec![ScalarValue::Int16(Some(i16::MIN)), ScalarValue::Int16(None)],
            ),
            (
                DataType::Int32,
                vec![ScalarValue::Int32(Some(i32::MIN)), ScalarValue::Int32(None)],
            ),
            (
                DataType::Int64,
                vec![ScalarValue::Int64(Some(i64::MIN)), ScalarValue::Int64(None)],
            ),
            (
                DataType::Float32,
                vec![
                    ScalarValue::Float32(Some(-0.0)),
                    ScalarValue::Float32(None),
                    ScalarValue::Float32(Some(f32::NAN)),
                ],
            ),
            (
                DataType::Float64,
                vec![
                    ScalarValue::Float64(Some(-0.0)),
                    ScalarValue::Float64(None),
                    ScalarValue::Float64(Some(f64::NAN)),
                ],
            ),
        ];
        for (ty, values) in cases {
            let codec = GroupStateCodec::new(vec![0], vec![ty.clone()], vec![1], vec![]);
            let counts: Vec<i64> = values
                .iter()
                .map(|value| i64::from(!value.is_null()))
                .collect();
            let states: Vec<_> = values
                .iter()
                .zip(&counts)
                .map(|(value, &non_null)| {
                    let mut agg = RunningAgg::new(0, &ty);
                    agg.restore_value(value);
                    group(3, vec![GroupAggState::Running { agg, non_null }])
                })
                .collect();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(vec![3; values.len()])),
                scalars_to_array(values, &ty),
                Arc::new(Int64Array::from(counts)),
            ];
            check_columns(&codec, &states, columns);
        }
    }

    #[test]
    fn widened_avg_decimal_and_multiset_columns_preserve_legacy_rows() {
        let kinds = vec![4, 4, 0, 1, 7, 9];
        let types = vec![
            DataType::Int16,
            DataType::Float32,
            DataType::Decimal128(12, 2),
            DataType::Utf8,
            DataType::Int64,
            DataType::Int64,
        ];
        let codec = GroupStateCodec::new(kinds.clone(), types.clone(), vec![1; 6], vec![]);
        let mut extreme = GroupAggState::new(1, &DataType::Utf8);
        if let GroupAggState::Extremes { extreme, .. } = &mut extreme {
            *extreme = Some(MinMaxKey::Str("\0\u{1f642}abcdefghijk".into()));
        }
        let first = group(
            10,
            vec![
                GroupAggState::Running {
                    agg: RunningAgg::AvgInt {
                        sum: -40000,
                        result: DataType::Int16,
                    },
                    non_null: 2,
                },
                GroupAggState::Running {
                    agg: RunningAgg::AvgFloat {
                        sum: 1.5,
                        result: DataType::Float32,
                    },
                    non_null: 3,
                },
                GroupAggState::Running {
                    agg: RunningAgg::SumDecimal {
                        sum: 12345,
                        scale: 2,
                        overflow: false,
                    },
                    non_null: 7,
                },
                extreme,
                GroupAggState::Distinct {
                    set: DistinctSet::new(&DataType::Int64),
                    live: 3,
                },
                GroupAggState::DistinctRunning {
                    counts: DistinctSet::new(&DataType::Int64),
                    agg: RunningAgg::SumI64(Some(17)),
                    live: 2,
                },
            ],
        );
        let mut empty = group(
            1,
            kinds
                .iter()
                .zip(&types)
                .map(|(&kind, ty)| GroupAggState::new(kind, ty))
                .collect(),
        );
        if let GroupAggState::Running {
            agg: RunningAgg::SumDecimal { overflow, .. },
            ..
        } = &mut empty.aggs[2]
        {
            *overflow = true;
        }
        let counts = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
        let columns = vec![
            counts(vec![10, 1]),
            counts(vec![-40000, 0]),
            counts(vec![2, 0]),
            Arc::new(arrow::array::Float64Array::from(vec![1.5, 0.0])),
            counts(vec![3, 0]),
            Arc::new(
                Decimal128Array::from(vec![Some(12345), None])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            counts(vec![7, 0]),
            Arc::new(StringArray::from(vec![
                Some("\0\u{1f642}abcdefghijk"),
                None,
            ])),
            counts(vec![0, 0]),
            counts(vec![3, 0]),
            counts(vec![0, 0]),
            Arc::new(Int64Array::from(vec![Some(17), None])),
            counts(vec![2, 0]),
        ];
        check_columns(&codec, &[first, empty], columns);
    }
}

#[cfg(test)]
mod local_distinct_cache_tests {
    use super::*;

    fn create() -> LocalGroupAggregator {
        LocalGroupAggregator::new(
            vec![7, 18],
            vec![0, 0],
            vec![1, 1],
            vec![],
            vec![0],
            vec![0, 1],
        )
    }

    fn batch(keys: Vec<i64>, values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn unused_cache_is_evicted_before_rejecting_live_state() {
        let small_groups = batch((0..32).collect(), vec![1; 32]);
        let larger_group = batch(vec![0; 64], (0..64).collect());
        let mut probe = create().with_memory_budget(1 << 20).unwrap();
        probe.update(&small_groups).unwrap();
        let budget = probe.memory.state_bytes as i64;
        let mut reused = create().with_memory_budget(budget).unwrap();
        reused.update(&small_groups).unwrap();
        reused.flush();
        assert_eq!(reused.cached_states.len(), 32);
        reused.update(&larger_group).unwrap();
        assert!(reused.cached_states.is_empty());
        assert!(reused.memory.state_bytes <= budget as usize);
        let mut fresh = create();
        fresh.update(&larger_group).unwrap();
        let actual = reused.flush();
        let expected = fresh.flush();
        // Membership-map iteration order is not a wire contract for integer DISTINCT.
        assert_eq!(actual.column(1), expected.column(1));
        assert_eq!(actual.column(2), expected.column(2));
    }

    #[test]
    fn large_bundles_bound_retained_cache_and_drop_releases_reservation() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16 << 20));
        let mut aggregate = create();
        aggregate
            .memory
            .attach_pool("cache-test", &pool, 0)
            .unwrap();
        aggregate
            .update(&batch((0..512).collect(), vec![1; 512]))
            .unwrap();
        assert_eq!(aggregate.flush().num_rows(), 512);
        assert_eq!(aggregate.cached_states.len(), 128);
        assert!(aggregate.cached_bytes() <= 1024 * 1024);
        assert_eq!(pool.reserved(), aggregate.cached_bytes());
        drop(aggregate);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn recycled_distinct_partials_match_fresh_bundles_and_account_retained_capacity() {
        let create = || {
            LocalGroupAggregator::new(
                vec![7, 18],
                vec![0, 0],
                vec![1, 1],
                vec![],
                vec![0],
                vec![0, 1],
            )
        };
        let mut reused = create().with_memory_budget(1 << 20).unwrap();
        for (key, value) in [(1, Some(7)), (2, None), (1, Some(-3)), (2, Some(7))] {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("v", DataType::Int64, true),
                ])),
                vec![
                    Arc::new(Int64Array::from(vec![key; 5])),
                    Arc::new(Int64Array::from(vec![value; 5])),
                ],
            )
            .unwrap();
            let mut fresh = create();
            fresh.update(&batch).unwrap();
            reused.update(&batch).unwrap();
            assert_eq!(reused.flush(), fresh.flush());
            assert!(reused.memory.state_bytes > 0);
            assert_eq!(reused.memory.state_bytes, reused.cached_bytes());
        }
        assert_eq!(reused.cached_states.len(), 1);
        assert!(reused.cached_bytes() < 1024 * 1024);
    }
}

#[cfg(test)]
mod listagg_partial_tests {
    use super::*;

    #[test]
    fn local_string_partials_merge_and_restore_with_null_only_groups() {
        let make = |second: bool| {
            RecordBatch::try_from_iter(vec![
                ("k", Arc::new(Int64Array::from(vec![0, 1, 0])) as ArrayRef),
                (
                    "v",
                    Arc::new(StringArray::from(if second {
                        vec![Some("b"), None, Some("a")]
                    } else {
                        vec![Some("a"), None, Some("")]
                    })) as ArrayRef,
                ),
                (
                    "separator",
                    Arc::new(StringArray::from(vec!["::"; 3])) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        for separator_column in [-1, 2] {
            let mut local = LocalGroupAggregator::new(
                vec![24, 3],
                vec![3, 0],
                vec![1, -1],
                vec![-1, -1],
                vec![0],
                vec![],
            );
            local.configure_arguments(vec![separator_column, -1]);
            let mut global =
                GroupAggregator::new(vec![24, 0], vec![3, 0], vec![2, 3], vec![0], true)
                    .with_count_columns(vec![1, -1])
                    .with_mini_batch();
            local.update(&make(false)).unwrap();
            let first = local.try_flush().unwrap();
            assert_eq!(first.num_columns(), 4);
            let separator = if separator_column < 0 { "," } else { "::" };
            let separators = first
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert!(separators.iter().all(|value| value == Some(separator)));
            assert_eq!(local.try_flush().unwrap().num_columns(), 4);
            global.update(&first, 0).unwrap();
            global.flush_mini_batch().unwrap();
            let mut restored = GroupAggregator::restore(
                vec![24, 0],
                vec![3, 0],
                vec![2, 3],
                vec![0],
                true,
                &global.snapshot(),
                0,
            )
            .with_count_columns(vec![1, -1])
            .with_mini_batch();
            local.update(&make(true)).unwrap();
            let second = local.try_flush().unwrap();
            global.update(&second, 0).unwrap();
            restored.update(&second, 0).unwrap();
            let output = global.flush_mini_batch().unwrap();
            assert_eq!(output, restored.flush_mini_batch().unwrap());
            let keys = output
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let values = output
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counts = output
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let kinds = output
                .column(3)
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            for row in 0..output.num_rows() {
                if kinds.value(row) == 1 {
                    continue;
                }
                if keys.value(row) == 0 {
                    assert_eq!(values.value(row), ["a", "", "b", "a"].join(separator));
                    assert_eq!(counts.value(row), 4);
                } else {
                    assert!(values.is_null(row));
                    assert_eq!(counts.value(row), 2);
                }
            }
        }
    }
}

#[cfg(test)]
mod retracting_partial_lifecycle_tests {
    use super::*;
    use arrow::array::Float64Array;

    fn partials(code: i64, sums: &[f64], counts: &[i64]) -> RecordBatch {
        let values: ArrayRef = if code == 6 {
            Arc::new(Float32Array::from_iter_values(
                sums.iter().map(|value| *value as f32),
            ))
        } else {
            Arc::new(Float64Array::from_iter_values(sums.iter().copied()))
        };
        RecordBatch::try_from_iter(vec![
            (
                "k",
                Arc::new(Int32Array::from(vec![1; sums.len()])) as ArrayRef,
            ),
            ("sum", values),
            (
                "count",
                Arc::new(Int64Array::from(counts.to_vec())) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    fn operator(code: i64) -> GroupAggregator {
        GroupAggregator::new(vec![0], vec![code], vec![1], vec![0], true)
            .with_count_columns(vec![2])
            .with_record_count_column(2)
            .with_mini_batch()
            .with_memory_budget(1 << 20)
            .unwrap()
    }

    fn assert_sum(batch: &RecordBatch, code: i64, value: f64, kind: i8) {
        assert_eq!(batch.num_rows(), 1);
        let expected = if code == 6 {
            ScalarValue::Float32(Some(value as f32))
        } else {
            ScalarValue::Float64(Some(value))
        };
        assert_eq!(
            ScalarValue::try_from_array(batch.column(1), 0).unwrap(),
            expected
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .value(0),
            kind
        );
    }

    #[test]
    fn temporary_empty_groups_keep_sum_adjustments_until_the_logical_flush() {
        for code in [6, 1] {
            let mut aggregate = operator(code);
            aggregate
                .update(&partials(code, &[1.0, -1.0, 2.0, 11.0], &[1, -1, 0, 1]), 0)
                .unwrap();
            assert_sum(&aggregate.flush_mini_batch().unwrap(), code, 13.0, 0);
            aggregate
                .update(&partials(code, &[-13.0], &[-1]), 0)
                .unwrap();
            assert_sum(&aggregate.flush_mini_batch().unwrap(), code, 13.0, 3);
            aggregate.update(&partials(code, &[5.0], &[1]), 0).unwrap();
            assert_sum(&aggregate.flush_mini_batch().unwrap(), code, 5.0, 0);
        }
    }

    #[test]
    fn retained_global_state_expires_when_the_bundle_merges_not_when_input_arrives() {
        for code in [6, 1] {
            let mut aggregate = operator(code).with_state_ttl(1000);
            aggregate.update(&partials(code, &[1.0], &[1]), 0).unwrap();
            assert_sum(&aggregate.flush_mini_batch_at(0).unwrap(), code, 1.0, 0);
            aggregate
                .update(&partials(code, &[2.0], &[1]), 500)
                .unwrap();
            assert_sum(&aggregate.flush_mini_batch_at(1500).unwrap(), code, 2.0, 0);
        }
    }
}

#[cfg(test)]
mod retracting_extreme_partial_tests {
    use super::*;
    #[test]
    fn local_extreme_maps_preserve_negative_deltas_and_reset_after_flush() {
        let batch = RecordBatch::try_from_iter(vec![
            ("k", Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef),
            ("v", Arc::new(Int64Array::from(vec![7, 2])) as ArrayRef),
            (
                ROW_KIND_COLUMN,
                Arc::new(Int8Array::from(vec![3, 0])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut local = LocalGroupAggregator::new(
            vec![38, 39],
            vec![0, 0],
            vec![1, 1],
            vec![],
            vec![0],
            vec![],
        );
        local.update(&batch).unwrap();
        let output = local.flush();
        assert_eq!(output.num_columns(), 3);
        for index in [1, 2] {
            let accumulator = output
                .column(index)
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .unwrap();
            assert_eq!(
                accumulator
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                2
            );
            assert_eq!(
                accumulator
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                1
            );
            let map = accumulator
                .column(2)
                .as_any()
                .downcast_ref::<arrow::array::ListArray>()
                .unwrap()
                .value(0);
            let entries = map
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .unwrap();
            assert_eq!(
                entries
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[2, 7]
            );
            assert_eq!(
                entries
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[1, -1]
            );
        }
        let empty = local.flush();
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(empty.schema(), output.schema());
        local.update(&batch.slice(1, 1)).unwrap();
        let next = local.flush();
        let accumulator = next
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StructArray>()
            .unwrap();
        let map = accumulator
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::ListArray>()
            .unwrap()
            .value(0);
        assert_eq!(map.len(), 1);
    }
}
