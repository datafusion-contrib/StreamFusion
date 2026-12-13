use crate::expression_protocol::{group_aggregate_kind, window_aggregate_kind};
mod shared_snapshot;
use crate::group_agg::WindowExtremeAccumulator;
use crate::*;

pub(crate) mod canonical_distinct;

mod counted_distinct;
mod floating_distinct;
pub(crate) use counted_distinct::CountedDistinctAccumulator;
pub(crate) const COUNT_DISTINCT_WITH_COUNTS: i64 =
    window_aggregate_kind::COUNT_DISTINCT_WITH_COUNTS;
mod floating_extreme;
mod floating_sum;
mod retracting_window;
mod scalar_extreme;
mod timestamp_extreme;
pub(crate) use scalar_extreme::{ScalarExtremeAccumulator, ScalarExtremeColumn};
mod window_count;
pub(crate) use window_count::WindowCountAccumulator;
mod zero_sum;
pub(crate) use retracting_window::{HIDDEN_LIVE_COUNT, LIVE_COUNT, RETRACT_COUNT, RETRACT_SUM};
pub(crate) use timestamp_extreme::TimestampExtremeAccumulator;

pub(crate) const RETRACTING_DECIMAL_SUM: i64 = group_aggregate_kind::RETRACTING_DECIMAL_SUM;
pub(crate) const RAW_SUM_PARTIAL: i64 = group_aggregate_kind::RAW_SUM_PARTIAL;

/// Builds a built-in aggregate over an int64 `value` column. SUM/MIN/MAX/COUNT all reduce an int64
/// column to a single int64 with single-scalar partial state, driven through DataFusion's
/// accumulator machinery.
/// Maps a value-type code (matching the JVM side) to the Arrow type of the value column.
pub(crate) fn value_data_type(code: i64) -> DataType {
    match code {
        0 => DataType::Int64,
        1 => DataType::Float64,
        2 => DataType::Int32,
        // 3 is a string value (MIN/MAX over a string, the Extremes multiset); 4/5/6 are narrow.
        3 => DataType::Utf8,
        4 => DataType::Int16,
        5 => DataType::Int8,
        6 => DataType::Float32,
        // Both Flink TIMESTAMP and TIMESTAMP_LTZ retain milliseconds and fractional nanos;
        // the logical distinction is restored by the JVM output row type.
        7 | 1000..=1009 => streamfusion_bridge::timestamp::timestamp_type(),
        8 => DataType::Date32,
        9 => DataType::Time32(arrow::datatypes::TimeUnit::Millisecond),
        10 => DataType::Boolean,
        // A retained value whose full type travels in Arrow. DISTINCT keys the actual scalar;
        // FIRST/LAST bind their schema from input or checkpoint fields before creating state.
        // Null also keeps these states off a fixed-type persistent element codec.
        100 => DataType::Null,
        // Decimal packs precision/scale into the code (2000 + precision*100 + scale), matching the
        // JVM side, so the per-aggregate value type carries them without a wider signature.
        c if c >= 2000 => {
            let packed = c - 2000;
            DataType::Decimal128((packed / 100) as u8, (packed % 100) as i8)
        }
        other => panic!("unsupported value type: {other}"),
    }
}

pub(crate) fn build_builtin(kind: i64, value_type: &DataType) -> AggregateFunctionExpr {
    let function: Arc<AggregateUDF> = match kind {
        group_aggregate_kind::SUM => sum_udaf(),
        group_aggregate_kind::MIN => min_udaf(),
        group_aggregate_kind::MAX => max_udaf(),
        group_aggregate_kind::COUNT | group_aggregate_kind::COUNT_DISTINCT => count_udaf(),
        other => panic!("unsupported builtin aggregate kind: {other}"),
    };
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        value_type.clone(),
        true,
    )]));
    let value = col("value", &schema).expect("value column");
    AggregateExprBuilder::new(function, vec![value])
        .schema(schema)
        .alias("result")
        .with_distinct(kind == group_aggregate_kind::COUNT_DISTINCT)
        .build()
        .expect("failed to build aggregate")
}

/// Average of an integer column matching the host engine's semantics: the sum accumulates in int64,
/// then integer division by the count truncates toward zero and the result is cast back to the
/// input integer type (Flink returns the integer type for AVG of integers, not a float). The
/// two-field partial state (sum, count) rides the general checkpoint path. `result_type` preserves
/// the declared integer width; an optional row-kind column supplies retraction signs.
#[derive(Debug)]
pub(crate) struct IntegerAvgAccumulator {
    sum: i64,
    count: i64,
    result_type: DataType,
}

impl IntegerAvgAccumulator {
    fn new(result_type: DataType) -> Self {
        IntegerAvgAccumulator {
            sum: 0,
            count: 0,
            result_type,
        }
    }

    fn update_integers<T: arrow::datatypes::ArrowPrimitiveType>(
        &mut self,
        values: &ArrayRef,
        changes: Option<&Int8Array>,
    ) where
        T::Native: Into<i64>,
    {
        let array = values
            .as_any()
            .downcast_ref::<arrow::array::PrimitiveArray<T>>()
            .expect("integer AVG input");
        for (row, value) in array.iter().enumerate() {
            if let Some(value) = value {
                let retract = changes.is_some_and(|kinds| matches!(kinds.value(row), 1 | 3));
                if retract {
                    self.sum = self.sum.wrapping_sub(value.into());
                    self.count = self.count.wrapping_sub(1);
                } else {
                    self.sum = self.sum.wrapping_add(value.into());
                    self.count = self.count.wrapping_add(1);
                }
            }
        }
    }
}

impl Accumulator for IntegerAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let changes = values
            .get(1)
            .map(|kinds| kinds.as_any().downcast_ref::<Int8Array>().unwrap());
        match self.result_type {
            DataType::Int8 => {
                self.update_integers::<arrow::datatypes::Int8Type>(&values[0], changes)
            }
            DataType::Int16 => {
                self.update_integers::<arrow::datatypes::Int16Type>(&values[0], changes)
            }
            DataType::Int32 => {
                self.update_integers::<arrow::datatypes::Int32Type>(&values[0], changes)
            }
            _ => self.update_integers::<arrow::datatypes::Int64Type>(&values[0], changes),
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        let sums = states[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum state int64");
        let counts = states[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count state int64");
        self.sum = sums.iter().flatten().fold(self.sum, i64::wrapping_add);
        self.count = counts.iter().flatten().fold(self.count, i64::wrapping_add);
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Int64(Some(self.sum)),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        Ok(integer_average(self.sum, self.count, &self.result_type))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Sum of an int32 column matching the host engine's semantics: the accumulator is itself int32 and
/// wraps on overflow (Flink keeps the input type and does not widen, unlike DataFusion's int64 sum).
/// The state mirrors Flink's SumAggFunction buffer exactly — the nullable sum alone, NULL until a
/// non-null value is seen — so it is a single-field mergeable partial: the two-phase local emits it
/// and the global merges it (skipping NULL partials, as Flink's merge expression does).
#[derive(Debug, Default)]
pub(crate) struct WrappingIntSumAccumulator {
    sum: Option<i32>,
}

impl Accumulator for WrappingIntSumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let array = values[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("value must be int32");
        for value in array.iter().flatten() {
            self.sum = Some(self.sum.unwrap_or(0).wrapping_add(value));
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        let sums = states[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("sum state int32");
        for value in sums.iter().flatten() {
            self.sum = Some(self.sum.unwrap_or(0).wrapping_add(value));
        }
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int32(self.sum)])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        Ok(ScalarValue::Int32(self.sum))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Decimal SUM with Flink's SumAggFunction semantics: the buffer is the nullable sum alone, an i128
/// at the input scale reported as DECIMAL(38, s). Overflow past DECIMAL(38, s) goes NULL (Flink's
/// fromBigDecimal, where DataFusion's decimal sum errors instead) but does NOT latch: Flink's
/// accumulate expression is `isNull(sum) ? value : sum + value`, so the next value resets an
/// overflowed sum — "empty" and "overflowed" are the same NULL buffer. The merge expression skips a
/// NULL partial (an overflowed bundle's contribution silently vanishes), which the single-field
/// state reproduces for the two-phase local/global split.
#[derive(Debug)]
pub(crate) struct DecimalSumAccumulator {
    sum: Option<i128>,
    scale: i8,
}

/// One Flink SUM accumulate/merge step: a NULL sum resets to the value, a live sum adds with
/// overflow past DECIMAL(38, _) going back to NULL.
fn decimal_sum_add(sum: Option<i128>, value: i128) -> Option<i128> {
    match sum {
        None => Some(value),
        Some(s) => s
            .checked_add(value)
            .filter(|t| *t > -DECIMAL128_MAX && *t < DECIMAL128_MAX),
    }
}

fn accumulate_decimal_sum(sum: &mut i128, overflow: &mut bool, value: i128) {
    let next = decimal_sum_add((!*overflow).then_some(*sum), value);
    *sum = next.unwrap_or(0);
    *overflow = next.is_none();
}

impl Accumulator for DecimalSumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let array = values[0]
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("value decimal128");
        for value in array.iter().flatten() {
            self.sum = decimal_sum_add(self.sum, value);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        let sums = states[0]
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("sum decimal128");
        for value in sums.iter().flatten() {
            self.sum = decimal_sum_add(self.sum, value);
        }
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Decimal128(self.sum, 38, self.scale)])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        Ok(ScalarValue::Decimal128(self.sum, 38, self.scale))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Decimal AVG with Flink's AvgAggFunction semantics: a (sum, count) buffer where the sum starts at
/// zero (not NULL) and overflow past DECIMAL(38, s) is sticky — Flink's AVG merges and accumulates
/// with a plain null-propagating plus, so once the sum goes NULL it stays NULL (unlike SUM's
/// reset-on-next-value). Evaluates by dividing sum by count with Flink's exact decimal division
/// (38-significant-digit quotient, then the HALF_UP rescale) at findAvgAggType's
/// DECIMAL(38, max(6, s)); a NULL sum or zero count evaluates to NULL.
#[derive(Debug)]
pub(crate) struct DecimalAvgAccumulator {
    sum: i128,
    count: i64,
    overflow: bool,
    scale: i8,
    retracting: bool,
}

impl DecimalAvgAccumulator {
    fn new(scale: i8, retracting: bool) -> Self {
        DecimalAvgAccumulator {
            sum: 0,
            count: 0,
            overflow: false,
            scale,
            retracting,
        }
    }
}

impl Accumulator for DecimalAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let array = values[0]
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("value decimal128");
        let changes = if self.retracting {
            values
                .get(1)
                .map(|kinds| kinds.as_any().downcast_ref::<Int8Array>().unwrap())
        } else {
            None
        };
        for (row, value) in array.iter().enumerate() {
            if let Some(value) = value {
                let retract = changes.is_some_and(|kinds| matches!(kinds.value(row), 1 | 3));
                accumulate_decimal(
                    &mut self.sum,
                    &mut self.overflow,
                    if retract { -value } else { value },
                );
                self.count = self.count.wrapping_add(if retract { -1 } else { 1 });
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        let sums = states[0]
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("sum decimal128");
        let counts = states[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count state int64");
        for row in 0..sums.len() {
            let count = if counts.is_null(row) {
                0
            } else {
                counts.value(row)
            };
            if sums.is_valid(row) {
                accumulate_decimal(&mut self.sum, &mut self.overflow, sums.value(row));
            } else if self.retracting || count > 0 {
                self.overflow = true;
            }
            self.count = self.count.wrapping_add(count);
        }
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        // Signed updates can leave a residual or overflow at count zero. An empty retracting
        // state therefore carries numeric zero; NULL unambiguously preserves sticky overflow.
        let sum = (!self.overflow && (self.retracting || self.count != 0)).then_some(self.sum);
        Ok(vec![
            ScalarValue::Decimal128(sum, 38, self.scale),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        let result_scale = self.scale.max(6);
        if self.overflow || self.count == 0 {
            return Ok(ScalarValue::Decimal128(None, 38, result_scale));
        }
        let (unscaled, qscale) = quotient_38_digits(self.sum, self.scale, self.count as i128, 0);
        Ok(ScalarValue::Decimal128(
            rescale_half_up(unscaled, qscale, 38, result_scale),
            38,
            result_scale,
        ))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Sum of a narrow integer column (smallint/tinyint) matching the host's semantics: the host keeps
/// the input type and casts back each accumulate step, so the running sum wraps at the narrow width.
/// We fold at int64 but wrap to the width on every step, and emit the narrow type. The state is
/// Flink's buffer — the nullable narrow sum alone (NULL until a non-null value is seen) — so it is
/// a single-field mergeable partial for the two-phase split. `data_type` is Int16 or Int8.
#[derive(Debug)]
pub(crate) struct WrappingNarrowSumAccumulator {
    sum: Option<i64>,
    data_type: DataType,
}

impl WrappingNarrowSumAccumulator {
    fn new(data_type: DataType) -> Self {
        WrappingNarrowSumAccumulator {
            sum: None,
            data_type,
        }
    }

    fn wrap(&self, value: i64) -> i64 {
        if self.data_type == DataType::Int16 {
            value as i16 as i64
        } else {
            value as i8 as i64
        }
    }

    fn fold_narrow(&mut self, array: &ArrayRef) {
        if self.data_type == DataType::Int16 {
            let array = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("value int16");
            for value in array.iter().flatten() {
                self.sum = Some(self.wrap(self.sum.unwrap_or(0) + i64::from(value)));
            }
        } else {
            let array = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("value int8");
            for value in array.iter().flatten() {
                self.sum = Some(self.wrap(self.sum.unwrap_or(0) + i64::from(value)));
            }
        }
    }

    fn narrow_scalar(&self) -> ScalarValue {
        if self.data_type == DataType::Int16 {
            ScalarValue::Int16(self.sum.map(|s| s as i16))
        } else {
            ScalarValue::Int8(self.sum.map(|s| s as i8))
        }
    }
}

impl Accumulator for WrappingNarrowSumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        self.fold_narrow(&values[0]);
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        self.fold_narrow(&states[0]);
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![self.narrow_scalar()])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        Ok(self.narrow_scalar())
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Average of a float column matching the host: the host accumulates the sum in double, divides by
/// the count in double, then narrows the result to float. The two-field partial state (sum, count)
/// rides the general checkpoint path.
#[derive(Debug, Default)]
pub(crate) struct FloatAvgAccumulator {
    sum: f64,
    count: i64,
}

impl Accumulator for FloatAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let array = values[0]
            .as_any()
            .downcast_ref::<Float32Array>()
            .expect("value float32");
        let changes = values
            .get(1)
            .map(|kinds| kinds.as_any().downcast_ref::<Int8Array>().unwrap());
        for (row, value) in array.iter().enumerate() {
            if let Some(value) = value {
                if changes.is_some_and(|kinds| matches!(kinds.value(row), 1 | 3)) {
                    self.sum -= f64::from(value);
                    self.count = self.count.wrapping_sub(1);
                } else {
                    self.sum += f64::from(value);
                    self.count = self.count.wrapping_add(1);
                }
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        let sums = states[0]
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .expect("sum f64");
        let counts = states[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count state int64");
        for sum in sums.iter().flatten() {
            self.sum += sum;
        }
        self.count = counts.iter().flatten().fold(self.count, i64::wrapping_add);
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(Some(self.sum)),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        let average = (self.count != 0).then(|| (self.sum / self.count as f64) as f32);
        Ok(ScalarValue::Float32(average))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Average of a double column matching the host: the sum accumulates in double, divided by the
/// count in double (no narrowing). DataFusion's own avg matches this, but the project routes AVG
/// through custom accumulators (integer AVG truncates), so this keeps the path uniform.
#[derive(Debug, Default)]
pub(crate) struct DoubleAvgAccumulator {
    sum: f64,
    count: i64,
}

impl Accumulator for DoubleAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        let array = values[0]
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .expect("f64");
        let changes = values
            .get(1)
            .map(|kinds| kinds.as_any().downcast_ref::<Int8Array>().unwrap());
        for (row, value) in array.iter().enumerate() {
            if let Some(value) = value {
                if changes.is_some_and(|kinds| matches!(kinds.value(row), 1 | 3)) {
                    self.sum -= value;
                    self.count = self.count.wrapping_sub(1);
                } else {
                    self.sum += value;
                    self.count = self.count.wrapping_add(1);
                }
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        let sums = states[0]
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .expect("sum f64");
        let counts = states[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count state int64");
        for sum in sums.iter().flatten() {
            self.sum += sum;
        }
        self.count = counts.iter().flatten().fold(self.count, i64::wrapping_add);
        Ok(())
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(Some(self.sum)),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<ScalarValue> {
        Ok(ScalarValue::Float64(
            (self.count != 0).then(|| self.sum / self.count as f64),
        ))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// The per-window aggregate. Built-in aggregates come from DataFusion; the averages and the
/// narrow/int32/float wrapping sums are small custom accumulators so their results match the host
/// exactly. All expose mergeable partial state, so windows accumulate incrementally and checkpoint
/// uniformly.
#[derive(Clone)]
pub(crate) enum WindowAggregate {
    Count,
    ZeroSum(DataType),
    RetractingSum(DataType),
    RetractingCount,
    Builtin(AggregateFunctionExpr),
    FloatingDistinctCount(AggregateFunctionExpr, DataType),
    CountedDistinct(DataType),
    RetractingExtreme { minimum: bool, value_type: DataType },
    IntegerAvg(DataType),
    WrappingIntSum,
    WrappingNarrowSum(DataType),
    FloatingSum(DataType),
    FloatAvg,
    DoubleAvg,
    FloatingExtreme { kind: i64, value_type: DataType },
    TimestampExtreme { minimum: bool },
    ScalarExtreme { minimum: bool, value_type: DataType },
    // Decimal SUM/AVG carry Flink's semantics, which DataFusion's decimal aggregates don't: SUM is
    // an i128 running sum at the input scale reported as DECIMAL(38, s) with overflow → NULL (not an
    // error), and AVG divides that sum by the non-null count with Flink's exact decimal division,
    // reported as findAvgAggType's DECIMAL(38, max(6, s)).
    DecimalSum { scale: i8 },
    DecimalAvg { scale: i8, retracting: bool },
}

impl WindowAggregate {
    pub(crate) fn state_requires_restore(&self) -> bool {
        match self {
            Self::Count
            | Self::CountedDistinct(_)
            | Self::FloatingSum(_)
            | Self::RetractingExtreme { .. } => false,
            Self::Builtin(aggregate)
                if !aggregate.is_distinct()
                    && matches!(aggregate.fun().name(), "sum" | "count" | "min" | "max") =>
            {
                false
            }
            _ => true,
        }
    }

    pub(crate) fn timestamp_column<'a>(
        &self,
        values: &'a ArrayRef,
    ) -> datafusion::common::Result<Option<streamfusion_bridge::timestamp::TimestampColumn<'a>>>
    {
        match self {
            Self::TimestampExtreme { .. } => Ok(Some(
                streamfusion_bridge::timestamp::TimestampColumn::try_new(values.as_ref())?,
            )),
            _ => Ok(None),
        }
    }

    pub(crate) fn scalar_column<'a>(
        &self,
        values: &'a ArrayRef,
    ) -> Option<ScalarExtremeColumn<'a>> {
        matches!(self, Self::ScalarExtreme { .. }).then(|| ScalarExtremeColumn::new(values))
    }

    fn new(kind: i64, value_type: &DataType) -> Self {
        match (kind, value_type) {
            (COUNT_DISTINCT_WITH_COUNTS, _) => WindowAggregate::CountedDistinct(value_type.clone()),
            (window_aggregate_kind::RETRACT_MIN | window_aggregate_kind::RETRACT_MAX, _) => {
                WindowAggregate::RetractingExtreme {
                    minimum: kind == window_aggregate_kind::RETRACT_MIN,
                    value_type: value_type.clone(),
                }
            }
            (
                window_aggregate_kind::SUM_ZERO,
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128(_, _),
            ) => WindowAggregate::ZeroSum(value_type.clone()),
            (RETRACT_SUM, DataType::Decimal128(_, scale)) => {
                WindowAggregate::RetractingSum(DataType::Decimal128(38, *scale))
            }
            (
                RETRACT_SUM,
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64,
            ) => WindowAggregate::RetractingSum(value_type.clone()),
            (RETRACT_COUNT | LIVE_COUNT | HIDDEN_LIVE_COUNT, _) => WindowAggregate::RetractingCount,
            // SUM over a narrow int keeps the host's narrow, wrapping semantics rather than widening.
            (window_aggregate_kind::SUM, DataType::Int32) => WindowAggregate::WrappingIntSum,
            (window_aggregate_kind::SUM, DataType::Int16 | DataType::Int8) => {
                WindowAggregate::WrappingNarrowSum(value_type.clone())
            }
            (window_aggregate_kind::SUM, DataType::Float32 | DataType::Float64) => {
                WindowAggregate::FloatingSum(value_type.clone())
            }
            (window_aggregate_kind::SUM, DataType::Decimal128(_, s)) => {
                WindowAggregate::DecimalSum { scale: *s }
            }
            (
                window_aggregate_kind::MIN | window_aggregate_kind::MAX,
                DataType::Float32 | DataType::Float64,
            ) => WindowAggregate::FloatingExtreme {
                kind,
                value_type: value_type.clone(),
            },
            (window_aggregate_kind::MIN | window_aggregate_kind::MAX, dt)
                if streamfusion_bridge::timestamp::is_timestamp(dt) =>
            {
                WindowAggregate::TimestampExtreme {
                    minimum: kind == window_aggregate_kind::MIN,
                }
            }
            (
                window_aggregate_kind::MIN | window_aggregate_kind::MAX,
                DataType::Date32
                | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                | DataType::Boolean,
            ) => WindowAggregate::ScalarExtreme {
                minimum: kind == window_aggregate_kind::MIN,
                value_type: value_type.clone(),
            },
            (window_aggregate_kind::COUNT_DISTINCT, DataType::Float32 | DataType::Float64) => {
                WindowAggregate::FloatingDistinctCount(
                    build_builtin(kind, value_type),
                    value_type.clone(),
                )
            }
            (
                window_aggregate_kind::SUM..=window_aggregate_kind::COUNT
                | window_aggregate_kind::COUNT_DISTINCT,
                _,
            ) => WindowAggregate::Builtin(build_builtin(kind, value_type)),
            // Float AVG sums in double and narrows to float; double AVG stays double; integer AVG
            // truncates to its type.
            (window_aggregate_kind::AVG, DataType::Float32) => WindowAggregate::FloatAvg,
            (window_aggregate_kind::AVG, DataType::Float64) => WindowAggregate::DoubleAvg,
            (window_aggregate_kind::AVG, DataType::Decimal128(_, s)) => {
                WindowAggregate::DecimalAvg {
                    scale: *s,
                    retracting: false,
                }
            }
            (window_aggregate_kind::AVG, _) => WindowAggregate::IntegerAvg(value_type.clone()),
            (other, _) => panic!("unsupported aggregate kind: {other}"),
        }
    }

    pub(crate) fn create_accumulator(&self) -> Box<dyn Accumulator> {
        match self {
            WindowAggregate::Count => Box::<WindowCountAccumulator>::default(),
            WindowAggregate::ZeroSum(value_type) => {
                Box::new(zero_sum::ZeroSumAccumulator::new(value_type))
            }
            WindowAggregate::RetractingSum(value_type) => match value_type {
                DataType::Decimal128(_, scale) => Box::new(
                    retracting_window::RetractingDecimalSumAccumulator::new(*scale),
                ),
                DataType::Float32 => {
                    Box::new(retracting_window::RetractingFloatingSumAccumulator::<
                        arrow::datatypes::Float32Type,
                    >::new(ScalarValue::Float32))
                }
                DataType::Float64 => {
                    Box::new(retracting_window::RetractingFloatingSumAccumulator::<
                        arrow::datatypes::Float64Type,
                    >::new(ScalarValue::Float64))
                }
                _ => Box::new(retracting_window::RetractingWindowAccumulator::new(Some(
                    value_type.clone(),
                ))),
            },
            WindowAggregate::RetractingCount => {
                Box::new(retracting_window::RetractingWindowAccumulator::new(None))
            }
            WindowAggregate::FloatingDistinctCount(_, value_type) => Box::new(
                floating_distinct::FloatingDistinctCountAccumulator::new(value_type),
            ),
            WindowAggregate::CountedDistinct(value_type) => {
                Box::new(CountedDistinctAccumulator::new(value_type))
            }
            WindowAggregate::RetractingExtreme {
                minimum,
                value_type,
            } => Box::new(WindowExtremeAccumulator::new(value_type, *minimum)),
            WindowAggregate::Builtin(aggregate) => aggregate
                .create_accumulator()
                .expect("failed to create accumulator"),
            WindowAggregate::IntegerAvg(result_type) => {
                Box::new(IntegerAvgAccumulator::new(result_type.clone()))
            }
            WindowAggregate::WrappingIntSum => Box::<WrappingIntSumAccumulator>::default(),
            WindowAggregate::WrappingNarrowSum(data_type) => {
                Box::new(WrappingNarrowSumAccumulator::new(data_type.clone()))
            }
            WindowAggregate::FloatingSum(DataType::Float32) => {
                Box::new(floating_sum::FloatingSumAccumulator::<
                    arrow::datatypes::Float32Type,
                >::new(ScalarValue::Float32))
            }
            WindowAggregate::FloatingSum(DataType::Float64) => {
                Box::new(floating_sum::FloatingSumAccumulator::<
                    arrow::datatypes::Float64Type,
                >::new(ScalarValue::Float64))
            }
            WindowAggregate::FloatingSum(other) => unreachable!("floating SUM type: {other}"),
            WindowAggregate::FloatAvg => Box::<FloatAvgAccumulator>::default(),
            WindowAggregate::DoubleAvg => Box::<DoubleAvgAccumulator>::default(),
            WindowAggregate::FloatingExtreme { kind, value_type } => Box::new(
                floating_extreme::FloatingExtremeAccumulator::new(*kind, value_type),
            ),
            WindowAggregate::ScalarExtreme {
                minimum,
                value_type,
            } => Box::new(ScalarExtremeAccumulator::new(*minimum, value_type)),
            WindowAggregate::TimestampExtreme { minimum } => Box::new(
                timestamp_extreme::TimestampExtremeAccumulator::new(*minimum),
            ),
            WindowAggregate::DecimalSum { scale } => Box::new(DecimalSumAccumulator {
                sum: None,
                scale: *scale,
            }),
            WindowAggregate::DecimalAvg { scale, retracting } => {
                Box::new(DecimalAvgAccumulator::new(*scale, *retracting))
            }
        }
    }

    pub(crate) fn state_fields(&self) -> Vec<Field> {
        match self {
            WindowAggregate::CountedDistinct(value_type) => {
                CountedDistinctAccumulator::fields(value_type)
            }
            WindowAggregate::RetractingExtreme { value_type, .. } => {
                WindowExtremeAccumulator::fields(value_type)
            }
            WindowAggregate::Count => vec![Field::new("count", DataType::Int64, false)],
            WindowAggregate::ZeroSum(_) => vec![Field::new("sum", self.result_type(), true)],
            WindowAggregate::RetractingSum(value_type) => vec![
                Field::new("sum", value_type.clone(), true),
                Field::new("count", DataType::Int64, false),
            ],
            WindowAggregate::RetractingCount => vec![Field::new("count", DataType::Int64, false)],
            WindowAggregate::Builtin(aggregate)
            | WindowAggregate::FloatingDistinctCount(aggregate, _) => aggregate
                .state_fields()
                .expect("state fields")
                .iter()
                .map(|field| field.as_ref().clone())
                .collect(),
            WindowAggregate::IntegerAvg(_) => vec![
                Field::new("sum", DataType::Int64, true),
                Field::new("count", DataType::Int64, true),
            ],
            // The custom SUMs mirror Flink's SumAggFunction buffer: the nullable sum alone, a
            // single-field mergeable partial (the two-phase local emits state[0]).
            WindowAggregate::WrappingIntSum => {
                vec![Field::new("sum", DataType::Int32, true)]
            }
            WindowAggregate::WrappingNarrowSum(data_type) => {
                vec![Field::new("sum", data_type.clone(), true)]
            }
            WindowAggregate::FloatingSum(value_type) => {
                vec![Field::new("sum", value_type.clone(), true)]
            }
            WindowAggregate::FloatingExtreme { value_type, .. } => {
                vec![Field::new("extreme", value_type.clone(), true)]
            }
            WindowAggregate::ScalarExtreme { value_type, .. } => {
                vec![Field::new("extreme", value_type.clone(), true)]
            }
            WindowAggregate::TimestampExtreme { .. } => vec![Field::new(
                "extreme",
                streamfusion_bridge::timestamp::timestamp_type(),
                true,
            )],
            WindowAggregate::DecimalSum { scale } => {
                vec![Field::new("sum", DataType::Decimal128(38, *scale), true)]
            }
            WindowAggregate::FloatAvg | WindowAggregate::DoubleAvg => vec![
                Field::new("sum", DataType::Float64, true),
                Field::new("count", DataType::Int64, true),
            ],
            WindowAggregate::DecimalAvg { scale, .. } => vec![
                Field::new("sum", DataType::Decimal128(38, *scale), true),
                Field::new("count", DataType::Int64, true),
            ],
        }
    }

    /// The aggregate's output type (e.g. int64 for a sum of int64, float64 for a sum of float64).
    pub(crate) fn result_type(&self) -> DataType {
        match self {
            WindowAggregate::RetractingExtreme { value_type, .. } => value_type.clone(),
            WindowAggregate::CountedDistinct(_) => DataType::Int64,
            WindowAggregate::Count => DataType::Int64,
            WindowAggregate::ZeroSum(value_type) => {
                RunningAgg::new(group_aggregate_kind::SUM_ZERO, value_type).result_type()
            }
            WindowAggregate::RetractingSum(value_type) => value_type.clone(),
            WindowAggregate::RetractingCount => DataType::Int64,
            WindowAggregate::Builtin(aggregate)
            | WindowAggregate::FloatingDistinctCount(aggregate, _) => {
                aggregate.field().data_type().clone()
            }
            WindowAggregate::IntegerAvg(result_type) => result_type.clone(),
            WindowAggregate::WrappingIntSum => DataType::Int32,
            WindowAggregate::WrappingNarrowSum(data_type) => data_type.clone(),
            WindowAggregate::FloatingSum(value_type) => value_type.clone(),
            WindowAggregate::FloatAvg => DataType::Float32,
            WindowAggregate::DoubleAvg => DataType::Float64,
            WindowAggregate::FloatingExtreme { value_type, .. } => value_type.clone(),
            WindowAggregate::ScalarExtreme { value_type, .. } => value_type.clone(),
            WindowAggregate::TimestampExtreme { .. } => {
                streamfusion_bridge::timestamp::timestamp_type()
            }
            WindowAggregate::DecimalSum { scale } => DataType::Decimal128(38, *scale),
            // Flink's findAvgAggType: DECIMAL(38, max(6, s)).
            WindowAggregate::DecimalAvg { scale, .. } => DataType::Decimal128(38, (*scale).max(6)),
        }
    }
}

/// Builds one aggregate per (kind, value-type code) pair, positionally. Per-aggregate value types
/// let a single window aggregate compute over different value columns (e.g. `SUM(a), SUM(b)`).
pub(crate) fn build_aggregates(kinds: &[i64], value_types: &[i64]) -> Vec<WindowAggregate> {
    let retracting = kinds
        .iter()
        .any(|kind| matches!(*kind, LIVE_COUNT | HIDDEN_LIVE_COUNT));
    kinds
        .iter()
        .zip(value_types)
        .map(|(&kind, &code)| {
            let mut aggregate = WindowAggregate::new(kind, &value_data_type(code));
            if let WindowAggregate::DecimalAvg {
                retracting: signed, ..
            } = &mut aggregate
            {
                *signed = retracting;
            }
            aggregate
        })
        .collect()
}

/// The Arrow types of every accumulator state field, flattened in snapshot order — the persistent
/// window store's value row schema, derived from the same state fields the blob snapshot types.
#[cfg(feature = "rocksdb-state")]
pub(crate) fn window_state_types(kinds: &[i64], value_types: &[i64]) -> Vec<DataType> {
    build_aggregates(kinds, value_types)
        .iter()
        .flat_map(WindowAggregate::state_fields)
        .map(|field| field.data_type().clone())
        .collect()
}

/// Exact numeric timestamp state; typed array reconstruction preserves the original schema.
pub(crate) fn compact_timestamp_scalar(
    column: &streamfusion_bridge::timestamp::TimestampColumn<'_>,
    row: usize,
) -> ScalarValue {
    ScalarValue::Decimal128(
        (!column.is_null(row)).then(|| column.value(row).expect("timestamp digits").nanos()),
        38,
        0,
    )
}

fn nested_scalar_type(value: &ScalarValue) -> Option<&DataType> {
    match value {
        ScalarValue::List(a) => Some(a.data_type()),
        ScalarValue::LargeList(a) => Some(a.data_type()),
        ScalarValue::FixedSizeList(a) => Some(a.data_type()),
        ScalarValue::Struct(a) => Some(a.data_type()),
        ScalarValue::Map(a) => Some(a.data_type()),
        _ => None,
    }
}

/// Builds an array from per-row scalars, using the given type for the empty case (where the
/// element type cannot be inferred from the values).
pub(crate) fn scalars_to_array(scalars: Vec<ScalarValue>, data_type: &DataType) -> ArrayRef {
    if scalars.is_empty() {
        return new_empty_array(data_type);
    }
    if streamfusion_bridge::timestamp::is_component_timestamp(data_type)
        && scalars
            .iter()
            .all(|value| matches!(value, ScalarValue::Decimal128(_, 38, 0)))
    {
        let array =
            streamfusion_bridge::timestamp::timestamp_array(scalars.into_iter().map(|value| {
                let ScalarValue::Decimal128(value, _, _) = value else {
                    unreachable!()
                };
                value.map(|nanos| {
                    streamfusion_bridge::timestamp::TimestampValue::from_nanos(nanos)
                        .expect("timestamp scalar range")
                })
            }));
        return arrow::array::make_array(
            array
                .to_data()
                .into_builder()
                .data_type(data_type.clone())
                .build()
                .expect("timestamp scalar schema"),
        );
    }
    let uniform_nested_schema = scalars
        .first()
        .and_then(nested_scalar_type)
        .is_some_and(|ty| {
            scalars
                .iter()
                .all(|value| nested_scalar_type(value) == Some(ty))
        });
    let scalars = if !uniform_nested_schema
        && matches!(
            data_type,
            DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Struct(_)
                | DataType::Map(_, _)
        ) {
        scalars
            .into_iter()
            .map(|value| {
                if value.data_type() == *data_type {
                    value
                } else {
                    let array = arrow::compute::cast(&value.to_array().unwrap(), data_type)
                        .expect("nested scalar schema");
                    ScalarValue::try_from_array(&array, 0).unwrap()
                }
            })
            .collect()
    } else {
        scalars
    };
    let array = ScalarValue::iter_to_array(scalars).expect("failed to build array");
    // For scalars the reconstructed type already equals `data_type` (no-op). For a nested type
    // (List/Struct/Map), ScalarValue reconstruction names the inner field generically (e.g. "item",
    // nullable) which need not match the declared column's field metadata; cast reconciles it so the
    // column's type matches the schema and RecordBatch assembly accepts it.
    if array.data_type() == data_type {
        array
    } else {
        arrow::compute::cast(&array, data_type)
            .expect("failed to cast reconstructed array to its column type")
    }
}

/// Exports intermediate state, retaining counted state and rebuilding draining factories.
/// DataFusion's `state` API is consuming for some implementations, such as string
/// `COUNT(DISTINCT ...)`, while merging the state back into other implementations would double
/// their values. Replacing the accumulator handles both contracts uniformly.
pub(crate) fn raw_accumulator(
    accumulator: &mut dyn Accumulator,
) -> Result<&mut dyn Accumulator, DataFusionError> {
    shared_snapshot::raw(accumulator)
}

pub(crate) fn accumulator_capture_growth(accumulator: &dyn Accumulator) -> usize {
    shared_snapshot::capture_growth(accumulator)
}

pub(crate) fn capture_accumulator(
    accumulator: &mut Box<dyn Accumulator>,
    aggregate: &Arc<WindowAggregate>,
) -> Box<dyn Accumulator> {
    shared_snapshot::capture(accumulator, aggregate)
}

pub(crate) fn snapshot_accumulator_state(
    accumulator: &mut Box<dyn Accumulator>,
    create: impl FnOnce() -> Box<dyn Accumulator>,
) -> Vec<ScalarValue> {
    let state = accumulator.state().expect("state");
    // Counted state is non-draining. Rebuilding would compact its map behind managed-memory
    // accounting, changing the live footprint without updating its reservation.
    if (accumulator.as_ref() as &dyn std::any::Any).is::<CountedDistinctAccumulator>()
        || shared_snapshot::counted(accumulator.as_ref())
    {
        return state;
    }
    let arrays: Vec<ArrayRef> = state
        .iter()
        .map(|scalar| scalar.to_array().expect("state array"))
        .collect();
    let mut replacement = create();
    restore_accumulator_state(&mut replacement, &arrays)
        .expect("failed to restore live accumulator state");
    *accumulator = replacement;
    state
}

pub(crate) fn window_group_is_live(
    live_count: Option<usize>,
    accumulators: &mut [Box<dyn Accumulator>],
) -> Result<bool, DataFusionError> {
    match live_count {
        Some(index) => Ok(accumulators[index].evaluate()? != ScalarValue::Int64(Some(0))),
        None => Ok(true),
    }
}

pub(crate) fn restore_accumulator_state(
    accumulator: &mut Box<dyn Accumulator>,
    states: &[ArrayRef],
) -> Result<(), DataFusionError> {
    if let Some(result) = shared_snapshot::restore(accumulator.as_mut(), states) {
        return result;
    }
    if let Some(counted) = (accumulator.as_mut() as &mut dyn std::any::Any)
        .downcast_mut::<CountedDistinctAccumulator>()
    {
        counted.restore_exact(states)
    } else if let Some(extreme) =
        (accumulator.as_mut() as &mut dyn std::any::Any).downcast_mut::<WindowExtremeAccumulator>()
    {
        extreme.restore_exact(states)
    } else {
        accumulator.merge_batch(states)
    }
}

/// A typed NULL scalar of the given type (the value an aggregate reports when it has no live input).
pub(crate) fn null_scalar(data_type: &DataType) -> ScalarValue {
    ScalarValue::try_from(data_type).expect("null scalar of type")
}

/// Estimated heap footprint of one group's accumulators.
pub(crate) fn accumulators_bytes(accumulators: &[Box<dyn Accumulator>]) -> usize {
    accumulators.iter().map(|a| a.size()).sum()
}

/// Event-time `OVER (PARTITION BY … ORDER BY rt RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`
/// aggregation: one never-evicting running accumulator set per partition key (an empty key, i.e. no
/// `PARTITION BY`, is the single-group case). Given a batch of already-complete rows (rowtime <= the
/// watermark), it folds them per key in rowtime order and returns each row's running aggregate. RANGE
/// means rows sharing a rowtime within a key share the post-fold value, so all rows of an rt group
/// are folded before any is read. Accumulators persist across calls (UNBOUNDED PRECEDING). Emits one
/// value per input row, in input order, so the caller can zip it back onto the passed-through columns.
/// One non-null value of the OVER value column, in the column's type.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Num {
    Timestamp(streamfusion_bridge::timestamp::TimestampValue),
    I64(i64),
    I32(i32),
    I16(i16),
    I8(i8),
    F64(f64),
    F32(f32),
    /// A DECIMAL value as its unscaled i128 (the scale is fixed per aggregate).
    I128(i128),
}

/// The OVER value column downcast once, so the per-row fold reads a typed value without a per-row
/// downcast. `None` for a null row (which the aggregates skip).
pub(crate) enum ValueColumn<'a> {
    Timestamp(streamfusion_bridge::timestamp::TimestampColumn<'a>),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    I16(&'a arrow::array::Int16Array),
    I8(&'a Int8Array),
    Date(&'a arrow::array::Date32Array),
    Time(&'a arrow::array::Time32MillisecondArray),
    Boolean(&'a BooleanArray),
    F64(&'a arrow::array::Float64Array),
    F32(&'a arrow::array::Float32Array),
    Decimal128(&'a Decimal128Array),
    // Any column read only for null-ness: COUNT over a non-numeric (e.g. ARRAY/MAP/ROW) value
    // column, where only "is this row non-null" matters. The dummy value is never folded (COUNT
    // ignores it), so the matcher admits this only for COUNT.
    NullOnly(&'a ArrayRef),
}

impl ValueColumn<'_> {
    pub(crate) fn at(&self, row: usize) -> Option<Num> {
        match self {
            ValueColumn::Timestamp(column) => (!column.is_null(row))
                .then(|| Num::Timestamp(column.value(row).expect("OVER timestamp value"))),
            ValueColumn::I64(a) => (!a.is_null(row)).then(|| Num::I64(a.value(row))),
            ValueColumn::I32(a) => (!a.is_null(row)).then(|| Num::I32(a.value(row))),
            ValueColumn::I16(a) => (!a.is_null(row)).then(|| Num::I16(a.value(row))),
            ValueColumn::I8(a) => (!a.is_null(row)).then(|| Num::I8(a.value(row))),
            ValueColumn::Date(a) => (!a.is_null(row)).then(|| Num::I32(a.value(row))),
            ValueColumn::Time(a) => (!a.is_null(row)).then(|| Num::I32(a.value(row))),
            ValueColumn::Boolean(a) => (!a.is_null(row)).then(|| Num::I32(i32::from(a.value(row)))),
            ValueColumn::F64(a) => (!a.is_null(row)).then(|| Num::F64(a.value(row))),
            ValueColumn::F32(a) => (!a.is_null(row)).then(|| Num::F32(a.value(row))),
            ValueColumn::Decimal128(a) => (!a.is_null(row)).then(|| Num::I128(a.value(row))),
            ValueColumn::NullOnly(a) => (!a.is_null(row)).then_some(Num::I64(0)),
        }
    }
}

/// Per-key running state for one OVER aggregate. Folded directly per row — no per-row DataFusion
/// accumulator call — matching DataFusion's accumulators exactly: integer SUM wraps on overflow (as
/// `sum_udaf` and the int-sum accumulator do), and all four skip null values. The value type is
/// fixed per aggregator, so each variant pairs a kind with that type. See divergences/11.
#[derive(Debug, Clone)]
pub(crate) enum RunningAgg {
    OverLag(Box<OverLag>),
    OverStringValue {
        value: Option<Arc<str>>,
        java_utf16: Option<Arc<[u16]>>,
        kind: i64,
    },
    OverTimestampValue {
        value: Option<streamfusion_bridge::timestamp::TimestampValue>,
        kind: i64,
    },
    OverI32Value {
        value: Option<i32>,
        kind: i64,
        data_type: DataType,
    },
    OverDecimalValue {
        value: Option<i128>,
        precision: u8,
        scale: i8,
        kind: i64,
    },
    ZeroSumInt {
        sum: i64,
        result: DataType,
    },
    SumI64(Option<i64>),
    MinI64(Option<i64>),
    MaxI64(Option<i64>),
    SumI32(Option<i32>),
    MinI32(Option<i32>),
    MaxI32(Option<i32>),
    SumF64(Option<f64>),
    MinF64(Option<f64>),
    MaxF64(Option<f64>),
    Count(i64),
    // SUM over DECIMAL(p, s): accumulate the unscaled i128 at the input scale; the result is
    // DECIMAL(38, s) (Flink's findSumAggType). Overflow is a NULL accumulator, which the next
    // non-null addition or subtraction replaces, matching SumAggFunction/SumWithRetractAggFunction.
    SumDecimal {
        sum: i128,
        scale: i8,
        overflow: bool,
    },
    // AVG over DECIMAL(p, s): the DECIMAL(38, s) running sum latches NULL on overflow;
    // the count lives in GroupAggState's `non_null`. The emit divides sum by count
    // with Flink's exact decimal division and reports DECIMAL(38, max(6, s)) — findAvgAggType's
    // derivation, the type the planner declares for the call.
    AvgDecimal {
        sum: i128,
        scale: i8,
        overflow: bool,
    },
    // MIN/MAX over DECIMAL(p, s): the value lives in the Extremes multiset (this variant is never
    // folded), so this carries only the precision/scale to report the result type DECIMAL(p, s).
    MinMaxDecimal {
        precision: u8,
        scale: i8,
    },
    // MIN/MAX over a string: likewise lives in the Extremes multiset; this only reports the result
    // type (the converter's Utf8). Never folded.
    MinMaxStr,
    MinMaxTimestamp,
    MinMaxScalar(DataType),
    TypedExtreme {
        value: Option<i32>,
        is_min: bool,
        data_type: DataType,
    },
    // FIRST_VALUE / LAST_VALUE: hold the first / most-recent non-null value seen (None until one
    // arrives → emits NULL, matching Flink, which ignores nulls in these functions).
    FirstI64(Option<i64>),
    LastI64(Option<i64>),
    FirstI32(Option<i32>),
    LastI32(Option<i32>),
    FirstF64(Option<f64>),
    LastF64(Option<f64>),
    // Narrow ints (SMALLINT/TINYINT) and 4-byte float keep the host's narrow result type: integer
    // SUM wraps at the input width, float SUM keeps 4-byte precision (matching the tumbling
    // WrappingNarrowSum / FloatSum). MIN/MAX/FIRST/LAST keep the value in its narrow type.
    SumI16(Option<i16>),
    MinI16(Option<i16>),
    MaxI16(Option<i16>),
    FirstI16(Option<i16>),
    LastI16(Option<i16>),
    SumI8(Option<i8>),
    MinI8(Option<i8>),
    MaxI8(Option<i8>),
    FirstI8(Option<i8>),
    LastI8(Option<i8>),
    SumF32(Option<f32>),
    MinF32(Option<f32>),
    MaxF32(Option<f32>),
    FirstF32(Option<f32>),
    LastF32(Option<f32>),
    // AVG: a running sum plus the non-null count (the count lives in GroupAggState's `non_null`, so
    // the variant carries only the sum and the declared result type). Matching Flink's AvgAggFunction:
    // the sum widens to BIGINT for any integer input and DOUBLE for float/double, the result casts back
    // to the input type, and the value is `count == 0 ? NULL : sum / count` (integer division truncates
    // toward zero). Decimal AVG is not modelled (the matcher leaves it on the host).
    AvgInt {
        sum: i64,
        result: DataType,
    },
    AvgFloat {
        sum: f64,
        result: DataType,
    },
    ZeroSumF32(f32),
    ZeroSumF64(f64),
    // The LOCAL half of a two-phase AVG (kind 8): the widened running sum alone — the count rides a
    // separate COUNT partial state. Folds like AvgInt/AvgFloat (any integer / float input widens),
    // but emits the raw sum, not a quotient; the global half divides after merging. Matching Flink's
    // AvgAggFunction, the sum starts at 0 and stays non-NULL (an all-null bundle emits 0, and the
    // count partial 0 lets the global ignore it); the decimal variant alone can go NULL, when the
    // bundle's sum overflows DECIMAL(38, s).
    AvgPartialSumInt(i64),
    AvgPartialSumFloat(f64),
    AvgPartialSumDecimal {
        sum: i128,
        scale: i8,
        overflow: bool,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum LagValue {
    Number(Num),
    Text {
        text: Arc<str>,
        cache: Option<Arc<[u16]>>,
    },
}

impl LagValue {
    fn owned_bytes(&self) -> usize {
        match self {
            Self::Number(_) => 0,
            Self::Text { text, cache } => {
                text.len() + cache.as_ref().map_or(0, |units| units.len() * 2)
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct OverLag {
    history: std::collections::VecDeque<Option<LagValue>>,
    offset: Option<usize>,
    has_default: bool,
    current: Option<LagValue>,
    history_bytes: usize,
    value_type: DataType,
}

impl OverLag {
    pub(crate) fn advance(
        &mut self,
        input: Option<LagValue>,
        default: impl FnOnce() -> Option<LagValue>,
    ) {
        let offset = self.offset.expect("constant LAG offset");
        if offset == 0 {
            self.current = input;
            return;
        }
        self.current = if self.history.len() == offset {
            self.remove_first()
        } else {
            default()
        };
        self.push(input);
    }

    pub(crate) fn advance_variable(
        &mut self,
        input: Option<LagValue>,
        offset: usize,
        default: impl FnOnce() -> Option<LagValue>,
    ) {
        // Flink keeps the row it returned. A later larger offset can reach that row.
        self.push(input);
        while self.history.len() > offset + 1 {
            self.remove_first();
        }
        self.current = if self.history.len() == offset + 1 {
            self.history.front().and_then(Clone::clone)
        } else {
            default()
        };
    }

    fn remove_first(&mut self) -> Option<LagValue> {
        let value = self.history.pop_front().flatten();
        self.history_bytes -= value.as_ref().map_or(0, LagValue::owned_bytes);
        value
    }

    fn push(&mut self, value: Option<LagValue>) {
        self.history_bytes += value.as_ref().map_or(0, LagValue::owned_bytes);
        self.history.push_back(value);
    }

    fn has_text(&self) -> bool {
        self.value_type == DataType::Utf8
    }

    fn history_field(value_type: DataType) -> Arc<Field> {
        Arc::new(Field::new("item", value_type, true))
    }

    pub(crate) fn state_types(&self) -> Vec<DataType> {
        let Some(offset) = self.offset else {
            let mut types = vec![DataType::List(Self::history_field(self.value_type.clone()))];
            if self.has_text() {
                types.push(DataType::List(Self::history_field(DataType::Binary)));
            }
            return types;
        };
        let width = offset.max(1);
        let mut types = vec![self.value_type.clone(); width];
        if self.has_text() {
            types.extend(std::iter::repeat_n(DataType::Binary, width));
        }
        if self.has_default {
            types.push(DataType::Int64);
        }
        types
    }

    fn value_scalar(&self, value: Option<&LagValue>) -> ScalarValue {
        match value {
            Some(LagValue::Number(value)) => num_to_scalar(&self.value_type, Some(*value)),
            Some(LagValue::Text { text, .. }) => ScalarValue::Utf8(Some(text.to_string())),
            None if self.has_text() => ScalarValue::Utf8(None),
            None => num_to_scalar(&self.value_type, None),
        }
    }

    fn cache_scalar(value: Option<&LagValue>) -> ScalarValue {
        let cache = match value {
            Some(LagValue::Text {
                cache: Some(cache), ..
            }) => Some(cache.iter().flat_map(|unit| unit.to_le_bytes()).collect()),
            _ => None,
        };
        ScalarValue::Binary(cache)
    }

    fn list(values: Vec<ScalarValue>, element: DataType) -> ScalarValue {
        let offsets = arrow::buffer::OffsetBuffer::from_lengths([values.len()]);
        let field = Self::history_field(element.clone());
        let array = scalars_to_array(values, &element);
        ScalarValue::List(Arc::new(ListArray::new(field, offsets, array, None)))
    }

    pub(crate) fn snapshot(&self) -> Vec<ScalarValue> {
        let Some(offset) = self.offset else {
            let values = self
                .history
                .iter()
                .map(|value| self.value_scalar(value.as_ref()));
            let mut state = vec![Self::list(values.collect(), self.value_type.clone())];
            if self.has_text() {
                let caches = self
                    .history
                    .iter()
                    .map(|value| Self::cache_scalar(value.as_ref()));
                state.push(Self::list(caches.collect(), DataType::Binary));
            }
            return state;
        };
        let leading_nulls = offset.max(1) - self.history.len();
        let slots = || {
            std::iter::repeat_n(None, leading_nulls).chain(self.history.iter().map(Option::as_ref))
        };
        let mut state = slots()
            .map(|value| self.value_scalar(value))
            .collect::<Vec<_>>();
        if self.has_text() {
            state.extend(slots().map(Self::cache_scalar));
        }
        if self.has_default {
            state.push(ScalarValue::Int64(Some(self.history.len() as i64)));
        }
        state
    }

    fn restore_value(value: &ScalarValue, cache: Option<&ScalarValue>) -> Option<LagValue> {
        match value {
            ScalarValue::Utf8(Some(text)) => {
                let cache = match cache {
                    Some(ScalarValue::Binary(Some(bytes))) => Some(
                        bytes
                            .chunks_exact(2)
                            .map(|pair| u16::from_le_bytes([pair[0], pair[1]]))
                            .collect(),
                    ),
                    _ => None,
                };
                Some(LagValue::Text {
                    text: Arc::from(text.as_str()),
                    cache,
                })
            }
            ScalarValue::Utf8(None) => None,
            _ => num_from_scalar(value).map(LagValue::Number),
        }
    }

    fn list_values(state: &ScalarValue) -> ArrayRef {
        let ScalarValue::List(list) = state else {
            unreachable!("variable LAG history");
        };
        list.value(0)
    }

    pub(crate) fn restore(&mut self, scalars: &[ScalarValue]) {
        self.history.clear();
        self.history_bytes = 0;
        self.current = None;
        let Some(offset) = self.offset else {
            let values = Self::list_values(&scalars[0]);
            let caches = self.has_text().then(|| Self::list_values(&scalars[1]));
            for index in 0..values.len() {
                let value = ScalarValue::try_from_array(&values, index).expect("LAG history value");
                let cache = caches.as_ref().map(|array| {
                    ScalarValue::try_from_array(array, index).expect("LAG history cache")
                });
                self.push(Self::restore_value(&value, cache.as_ref()));
            }
            return;
        };
        let width = offset.max(1);
        let length = if self.has_default {
            let ScalarValue::Int64(Some(length)) = scalars.last().expect("LAG state") else {
                unreachable!("LAG history length");
            };
            *length as usize
        } else {
            offset
        };
        for index in offset - length..offset {
            let cache = self.has_text().then(|| &scalars[width + index]);
            self.push(Self::restore_value(&scalars[index], cache));
        }
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.history.capacity() * std::mem::size_of::<Option<LagValue>>()
            + self.history_bytes
            + self.current.as_ref().map_or(0, LagValue::owned_bytes)
    }

    pub(crate) fn text(&self) -> (Option<Arc<str>>, Option<Arc<[u16]>>) {
        match &self.current {
            Some(LagValue::Text { text, cache }) => (Some(text.clone()), cache.clone()),
            None => (None, None),
            _ => unreachable!("string LAG result"),
        }
    }

    pub(crate) fn timestamp(&self) -> Option<streamfusion_bridge::timestamp::TimestampValue> {
        match self.current {
            Some(LagValue::Number(Num::Timestamp(value))) => Some(value),
            None => None,
            _ => unreachable!("timestamp LAG result"),
        }
    }
}

impl RunningAgg {
    pub(crate) fn new_over(kind: i64, value_type: &DataType) -> Self {
        if let Some(arguments) = crate::over_agg::lag_arguments(kind) {
            return Self::OverLag(Box::new(OverLag {
                history: std::collections::VecDeque::new(),
                offset: arguments.offset,
                has_default: arguments.default_column.is_some(),
                current: None,
                history_bytes: 0,
                value_type: value_type.clone(),
            }));
        }
        if matches!(
            kind,
            group_aggregate_kind::MIN
                | group_aggregate_kind::MAX
                | group_aggregate_kind::FIRST_VALUE_LEGACY
                | group_aggregate_kind::LAST_VALUE_LEGACY
        ) && *value_type == DataType::Utf8
        {
            return Self::OverStringValue {
                value: None,
                java_utf16: None,
                kind,
            };
        }
        if matches!(
            kind,
            group_aggregate_kind::MIN
                | group_aggregate_kind::MAX
                | group_aggregate_kind::FIRST_VALUE_LEGACY
                | group_aggregate_kind::LAST_VALUE_LEGACY
        ) && streamfusion_bridge::timestamp::is_timestamp(value_type)
        {
            return Self::OverTimestampValue { value: None, kind };
        }
        if let (
            group_aggregate_kind::MIN
            | group_aggregate_kind::MAX
            | group_aggregate_kind::FIRST_VALUE_LEGACY
            | group_aggregate_kind::LAST_VALUE_LEGACY,
            DataType::Decimal128(precision, scale),
        ) = (kind, value_type)
        {
            return Self::OverDecimalValue {
                value: None,
                precision: *precision,
                scale: *scale,
                kind,
            };
        }
        if matches!(
            kind,
            group_aggregate_kind::MIN
                | group_aggregate_kind::MAX
                | group_aggregate_kind::FIRST_VALUE_LEGACY
                | group_aggregate_kind::LAST_VALUE_LEGACY
        ) && matches!(
            value_type,
            DataType::Date32
                | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                | DataType::Boolean
        ) {
            return Self::OverI32Value {
                value: None,
                kind,
                data_type: value_type.clone(),
            };
        }
        Self::new(kind, value_type)
    }

    pub(crate) fn new(kind: i64, value_type: &DataType) -> Self {
        use RunningAgg::*;
        if kind == RAW_SUM_PARTIAL {
            return Self::new(group_aggregate_kind::SUM, value_type);
        }
        if kind == RETRACTING_DECIMAL_SUM {
            let DataType::Decimal128(_, scale) = value_type else {
                panic!("retracting decimal sum requires a decimal value");
            };
            return SumDecimal {
                sum: 0,
                scale: *scale,
                overflow: true,
            };
        }
        if matches!(
            kind,
            group_aggregate_kind::SUM_ZERO
                | group_aggregate_kind::SUM_ZERO_MERGE
                | group_aggregate_kind::SUM_ZERO_DISTINCT
        ) {
            return match value_type {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    ZeroSumInt {
                        sum: 0,
                        result: value_type.clone(),
                    }
                }
                DataType::Float32 => ZeroSumF32(0.0),
                DataType::Float64 => ZeroSumF64(0.0),
                DataType::Decimal128(_, scale) => AvgPartialSumDecimal {
                    sum: 0,
                    scale: *scale,
                    overflow: false,
                },
                other => panic!("unsupported SUM0 value type: {other:?}"),
            };
        }
        if kind == group_aggregate_kind::AVG_DISTINCT_PARTIAL_SUM {
            let sum_type = match value_type {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    DataType::Int64
                }
                DataType::Decimal128(_, scale) => DataType::Decimal128(38, *scale),
                DataType::Float32 | DataType::Float64 => DataType::Float64,
                other => panic!("unsupported distinct average partial type: {other:?}"),
            };
            return Self::new(group_aggregate_kind::AVG_PARTIAL_SUM, &sum_type);
        }
        if matches!(
            kind,
            group_aggregate_kind::MIN_APPEND | group_aggregate_kind::MAX_APPEND
        ) && *value_type == DataType::Utf8
        {
            return OverStringValue {
                value: None,
                java_utf16: None,
                kind,
            };
        }
        if matches!(
            kind,
            group_aggregate_kind::MIN_APPEND | group_aggregate_kind::MAX_APPEND
        ) && matches!(
            value_type,
            DataType::Date32
                | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                | DataType::Boolean
        ) {
            return TypedExtreme {
                value: None,
                is_min: kind == group_aggregate_kind::MIN_APPEND,
                data_type: value_type.clone(),
            };
        }
        if kind == group_aggregate_kind::COUNT || kind == group_aggregate_kind::COUNT_DISTINCT {
            return Count(0); // COUNT and COUNT(DISTINCT) both report a bigint count
        }
        // SUM(DISTINCT) (kind 9) runs a plain SUM inside its distinct set (GroupAggState wraps it);
        // AVG(DISTINCT), kind 17, similarly wraps AVG. Kinds 10/11 are MIN/MAX over an
        // insert-only input: no retraction can ever arrive, so they run as the plain single-value
        // extremes instead of the retractable multiset.
        let kind = match kind {
            group_aggregate_kind::SUM_DISTINCT => group_aggregate_kind::SUM,
            group_aggregate_kind::AVG_DISTINCT => group_aggregate_kind::AVG, // AVG(DISTINCT) wraps the ordinary widened sum/count state.
            group_aggregate_kind::MIN_APPEND => group_aggregate_kind::MIN,
            group_aggregate_kind::MAX_APPEND => group_aggregate_kind::MAX,
            kind => kind,
        };
        // kind: 0=SUM, 1=MIN, 2=MAX, 5=FIRST_VALUE, 6=LAST_VALUE (3=COUNT handled above).
        match (kind, value_type) {
            (group_aggregate_kind::SUM, DataType::Int64) => SumI64(None),
            (group_aggregate_kind::MIN, DataType::Int64) => MinI64(None),
            (group_aggregate_kind::MAX, DataType::Int64) => MaxI64(None),
            (group_aggregate_kind::FIRST_VALUE_LEGACY, DataType::Int64) => FirstI64(None),
            (group_aggregate_kind::LAST_VALUE_LEGACY, DataType::Int64) => LastI64(None),
            (group_aggregate_kind::SUM, DataType::Int32) => SumI32(None),
            (group_aggregate_kind::MIN, DataType::Int32) => MinI32(None),
            (group_aggregate_kind::MAX, DataType::Int32) => MaxI32(None),
            (group_aggregate_kind::FIRST_VALUE_LEGACY, DataType::Int32) => FirstI32(None),
            (group_aggregate_kind::LAST_VALUE_LEGACY, DataType::Int32) => LastI32(None),
            (group_aggregate_kind::SUM, DataType::Float64) => SumF64(None),
            (group_aggregate_kind::MIN, DataType::Float64) => MinF64(None),
            (group_aggregate_kind::MAX, DataType::Float64) => MaxF64(None),
            (group_aggregate_kind::FIRST_VALUE_LEGACY, DataType::Float64) => FirstF64(None),
            (group_aggregate_kind::LAST_VALUE_LEGACY, DataType::Float64) => LastF64(None),
            (group_aggregate_kind::SUM, DataType::Int16) => SumI16(None),
            (group_aggregate_kind::MIN, DataType::Int16) => MinI16(None),
            (group_aggregate_kind::MAX, DataType::Int16) => MaxI16(None),
            (group_aggregate_kind::FIRST_VALUE_LEGACY, DataType::Int16) => FirstI16(None),
            (group_aggregate_kind::LAST_VALUE_LEGACY, DataType::Int16) => LastI16(None),
            (group_aggregate_kind::SUM, DataType::Int8) => SumI8(None),
            (group_aggregate_kind::MIN, DataType::Int8) => MinI8(None),
            (group_aggregate_kind::MAX, DataType::Int8) => MaxI8(None),
            (group_aggregate_kind::FIRST_VALUE_LEGACY, DataType::Int8) => FirstI8(None),
            (group_aggregate_kind::LAST_VALUE_LEGACY, DataType::Int8) => LastI8(None),
            (group_aggregate_kind::SUM, DataType::Float32) => SumF32(None),
            (group_aggregate_kind::MIN, DataType::Float32) => MinF32(None),
            (group_aggregate_kind::MAX, DataType::Float32) => MaxF32(None),
            (group_aggregate_kind::FIRST_VALUE_LEGACY, DataType::Float32) => FirstF32(None),
            (group_aggregate_kind::LAST_VALUE_LEGACY, DataType::Float32) => LastF32(None),
            // AVG(integer) — sum widens to BIGINT, result casts back to the input type on emit.
            (
                group_aggregate_kind::AVG,
                DataType::Int64 | DataType::Int32 | DataType::Int16 | DataType::Int8,
            ) => AvgInt {
                sum: 0,
                result: value_type.clone(),
            },
            // Two-phase AVG's local sum partial: the declared type is the WIDENED partial type
            // (BIGINT for integer inputs, DOUBLE for float/double — Flink's AvgAggFunction).
            (group_aggregate_kind::AVG_PARTIAL_SUM, DataType::Int64) => AvgPartialSumInt(0),
            (group_aggregate_kind::AVG_PARTIAL_SUM, DataType::Float64) => AvgPartialSumFloat(0.0),
            (group_aggregate_kind::AVG_PARTIAL_SUM, DataType::Decimal128(_, s)) => {
                AvgPartialSumDecimal {
                    sum: 0,
                    scale: *s,
                    overflow: false,
                }
            }
            // AVG(float/double) — sum in DOUBLE, result casts back to the input type on emit.
            (group_aggregate_kind::AVG, DataType::Float64 | DataType::Float32) => AvgFloat {
                sum: 0.0,
                result: value_type.clone(),
            },
            // SUM(DECIMAL(_, s)) — accumulate the unscaled i128 at scale s; result is DECIMAL(38, s).
            (group_aggregate_kind::SUM, DataType::Decimal128(_, s)) => SumDecimal {
                sum: 0,
                scale: *s,
                overflow: false,
            },
            // AVG(DECIMAL(_, s)) — SUM's accumulator plus the exact divide on emit.
            (group_aggregate_kind::AVG, DataType::Decimal128(_, s)) => AvgDecimal {
                sum: 0,
                scale: *s,
                overflow: false,
            },
            // MIN/MAX(DECIMAL(p, s)) — the extreme lives in the multiset; result is DECIMAL(p, s).
            (group_aggregate_kind::MIN | group_aggregate_kind::MAX, DataType::Decimal128(p, s)) => {
                MinMaxDecimal {
                    precision: *p,
                    scale: *s,
                }
            }
            // MIN/MAX(string) — the extreme lives in the multiset; result is the converter's Utf8.
            (
                group_aggregate_kind::MIN | group_aggregate_kind::MAX,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) => MinMaxStr,
            (group_aggregate_kind::MIN | group_aggregate_kind::MAX, dt)
                if streamfusion_bridge::timestamp::is_timestamp(dt) =>
            {
                MinMaxTimestamp
            }
            (
                group_aggregate_kind::MIN | group_aggregate_kind::MAX,
                dt @ (DataType::Date32
                | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
                | DataType::Boolean),
            ) => MinMaxScalar(dt.clone()),
            (k, other) => panic!("unsupported OVER aggregate kind {k} for value type {other:?}"),
        }
    }

    /// Folds one non-null value into the running state.
    pub(crate) fn fold(&mut self, value: Num) {
        use RunningAgg::*;
        match (self, value) {
            (OverTimestampValue { value, kind }, Num::Timestamp(candidate)) => {
                if value.is_none_or(|current| match *kind {
                    group_aggregate_kind::MIN => candidate < current,
                    group_aggregate_kind::MAX => candidate > current,
                    group_aggregate_kind::FIRST_VALUE_LEGACY => false,
                    group_aggregate_kind::LAST_VALUE_LEGACY => true,
                    _ => unreachable!("timestamp value aggregate kind"),
                }) {
                    *value = Some(candidate);
                }
            }
            (OverI32Value { value, kind, .. }, Num::I32(candidate)) => {
                if value.is_none_or(|current| match *kind {
                    group_aggregate_kind::MIN => candidate < current,
                    group_aggregate_kind::MAX => candidate > current,
                    group_aggregate_kind::FIRST_VALUE_LEGACY => false,
                    group_aggregate_kind::LAST_VALUE_LEGACY => true,
                    _ => unreachable!("typed 32-bit value aggregate kind"),
                }) {
                    *value = Some(candidate);
                }
            }
            (OverDecimalValue { value, kind, .. }, Num::I128(candidate)) => {
                if value.is_none_or(|current| match *kind {
                    group_aggregate_kind::MIN => candidate < current,
                    group_aggregate_kind::MAX => candidate > current,
                    group_aggregate_kind::FIRST_VALUE_LEGACY => false,
                    group_aggregate_kind::LAST_VALUE_LEGACY => true,
                    _ => unreachable!("decimal value aggregate kind"),
                }) {
                    *value = Some(candidate);
                }
            }
            (ZeroSumF32(sum), Num::F32(v)) => *sum += v,
            (ZeroSumF64(sum), Num::F64(v)) => *sum += v,
            (ZeroSumInt { sum, .. }, Num::I64(v)) => *sum = sum.wrapping_add(v),
            (ZeroSumInt { sum, .. }, Num::I32(v)) => *sum = sum.wrapping_add(v as i64),
            (ZeroSumInt { sum, .. }, Num::I16(v)) => *sum = sum.wrapping_add(v as i64),
            (ZeroSumInt { sum, .. }, Num::I8(v)) => *sum = sum.wrapping_add(v as i64),
            (TypedExtreme { value, is_min, .. }, Num::I32(v)) => {
                *value = Some(value.map_or(v, |old| if *is_min { old.min(v) } else { old.max(v) }));
            }
            (SumI64(s), Num::I64(v)) => *s = Some(s.unwrap_or(0).wrapping_add(v)),
            (MinI64(m), Num::I64(v)) => *m = Some(m.map_or(v, |x| x.min(v))),
            (MaxI64(m), Num::I64(v)) => *m = Some(m.map_or(v, |x| x.max(v))),
            (SumI32(s), Num::I32(v)) => *s = Some(s.unwrap_or(0).wrapping_add(v)),
            (MinI32(m), Num::I32(v)) => *m = Some(m.map_or(v, |x| x.min(v))),
            (MaxI32(m), Num::I32(v)) => *m = Some(m.map_or(v, |x| x.max(v))),
            (SumF64(s), Num::F64(v)) => *s = Some(s.map_or(v, |sum| sum + v)),
            (MinF64(m), Num::F64(v)) => *m = Some(m.map_or(v, |x| if v < x { v } else { x })),
            (MaxF64(m), Num::F64(v)) => *m = Some(m.map_or(v, |x| if v > x { v } else { x })),
            (Count(c), _) => *c = c.wrapping_add(1),
            (SumDecimal { sum, overflow, .. }, Num::I128(v)) => {
                accumulate_decimal_sum(sum, overflow, v)
            }
            (AvgDecimal { sum, overflow, .. }, Num::I128(v)) => {
                accumulate_decimal(sum, overflow, v)
            }
            // FIRST_VALUE keeps the earliest value (set once); LAST_VALUE takes the most recent.
            (FirstI64(f), Num::I64(v)) => *f = Some(f.unwrap_or(v)),
            (LastI64(l), Num::I64(v)) => *l = Some(v),
            (FirstI32(f), Num::I32(v)) => *f = Some(f.unwrap_or(v)),
            (LastI32(l), Num::I32(v)) => *l = Some(v),
            (FirstF64(f), Num::F64(v)) => *f = Some(f.unwrap_or(v)),
            (LastF64(l), Num::F64(v)) => *l = Some(v),
            (SumI16(s), Num::I16(v)) => *s = Some(s.unwrap_or(0).wrapping_add(v)),
            (MinI16(m), Num::I16(v)) => *m = Some(m.map_or(v, |x| x.min(v))),
            (MaxI16(m), Num::I16(v)) => *m = Some(m.map_or(v, |x| x.max(v))),
            (FirstI16(f), Num::I16(v)) => *f = Some(f.unwrap_or(v)),
            (LastI16(l), Num::I16(v)) => *l = Some(v),
            (SumI8(s), Num::I8(v)) => *s = Some(s.unwrap_or(0).wrapping_add(v)),
            (MinI8(m), Num::I8(v)) => *m = Some(m.map_or(v, |x| x.min(v))),
            (MaxI8(m), Num::I8(v)) => *m = Some(m.map_or(v, |x| x.max(v))),
            (FirstI8(f), Num::I8(v)) => *f = Some(f.unwrap_or(v)),
            (LastI8(l), Num::I8(v)) => *l = Some(v),
            (SumF32(s), Num::F32(v)) => *s = Some(s.map_or(v, |sum| sum + v)),
            (MinF32(m), Num::F32(v)) => *m = Some(m.map_or(v, |x| if v < x { v } else { x })),
            (MaxF32(m), Num::F32(v)) => *m = Some(m.map_or(v, |x| if v > x { v } else { x })),
            (FirstF32(f), Num::F32(v)) => *f = Some(f.unwrap_or(v)),
            (LastF32(l), Num::F32(v)) => *l = Some(v),
            // AVG: sum widens to the running type; the count is tracked by GroupAggState's `non_null`.
            (AvgInt { sum, .. }, Num::I64(v)) => *sum = sum.wrapping_add(v),
            (AvgInt { sum, .. }, Num::I32(v)) => *sum = sum.wrapping_add(v as i64),
            (AvgInt { sum, .. }, Num::I16(v)) => *sum = sum.wrapping_add(v as i64),
            (AvgInt { sum, .. }, Num::I8(v)) => *sum = sum.wrapping_add(v as i64),
            (AvgFloat { sum, .. }, Num::F64(v)) => *sum += v,
            (AvgFloat { sum, .. }, Num::F32(v)) => *sum += v as f64,
            (AvgPartialSumInt(sum), Num::I64(v)) => *sum = sum.wrapping_add(v),
            (AvgPartialSumInt(sum), Num::I32(v)) => *sum = sum.wrapping_add(v as i64),
            (AvgPartialSumInt(sum), Num::I16(v)) => *sum = sum.wrapping_add(v as i64),
            (AvgPartialSumInt(sum), Num::I8(v)) => *sum = sum.wrapping_add(v as i64),
            (AvgPartialSumFloat(sum), Num::F64(v)) => *sum += v,
            (AvgPartialSumFloat(sum), Num::F32(v)) => *sum += v as f64,
            (AvgPartialSumDecimal { sum, overflow, .. }, Num::I128(v)) => {
                accumulate_decimal(sum, overflow, v)
            }
            _ => unreachable!("OVER value type does not match aggregate state"),
        }
    }

    /// Reverses one value out of the running state — the changelog retraction of {@link #fold}. Only
    /// the additive aggregates support it: SUM subtracts, COUNT decrements. MIN/MAX cannot be
    /// retracted incrementally, so they are never admitted over a retracting input.
    pub(crate) fn retract(&mut self, value: Num) {
        use RunningAgg::*;
        match (self, value) {
            (ZeroSumF32(sum), Num::F32(v)) => *sum -= v,
            (ZeroSumF64(sum), Num::F64(v)) => *sum -= v,
            (ZeroSumInt { sum, .. }, Num::I64(v)) => *sum = sum.wrapping_sub(v),
            (ZeroSumInt { sum, .. }, Num::I32(v)) => *sum = sum.wrapping_sub(v as i64),
            (ZeroSumInt { sum, .. }, Num::I16(v)) => *sum = sum.wrapping_sub(v as i64),
            (ZeroSumInt { sum, .. }, Num::I8(v)) => *sum = sum.wrapping_sub(v as i64),
            (SumI64(s), Num::I64(v)) => *s = Some(s.unwrap_or(0).wrapping_sub(v)),
            (SumI32(s), Num::I32(v)) => *s = Some(s.unwrap_or(0).wrapping_sub(v)),
            (SumF64(s), Num::F64(v)) => *s = Some(s.unwrap_or(0.0) - v),
            (SumI16(s), Num::I16(v)) => *s = Some(s.unwrap_or(0).wrapping_sub(v)),
            (SumI8(s), Num::I8(v)) => *s = Some(s.unwrap_or(0).wrapping_sub(v)),
            (SumF32(s), Num::F32(v)) => *s = Some(s.unwrap_or(0.0) - v),
            (Count(c), _) => *c = c.wrapping_sub(1),
            (SumDecimal { sum, overflow, .. }, Num::I128(v)) => {
                accumulate_decimal_sum(sum, overflow, v.wrapping_neg())
            }
            (AvgDecimal { sum, overflow, .. }, Num::I128(v)) => {
                accumulate_decimal(sum, overflow, v.wrapping_neg())
            }
            (AvgInt { sum, .. }, Num::I64(v)) => *sum = sum.wrapping_sub(v),
            (AvgInt { sum, .. }, Num::I32(v)) => *sum = sum.wrapping_sub(v as i64),
            (AvgInt { sum, .. }, Num::I16(v)) => *sum = sum.wrapping_sub(v as i64),
            (AvgInt { sum, .. }, Num::I8(v)) => *sum = sum.wrapping_sub(v as i64),
            (AvgFloat { sum, .. }, Num::F64(v)) => *sum -= v,
            (AvgFloat { sum, .. }, Num::F32(v)) => *sum -= v as f64,
            (AvgPartialSumInt(sum), Num::I64(v)) => *sum = sum.wrapping_sub(v),
            (AvgPartialSumInt(sum), Num::I32(v)) => *sum = sum.wrapping_sub(v as i64),
            (AvgPartialSumInt(sum), Num::I16(v)) => *sum = sum.wrapping_sub(v as i64),
            (AvgPartialSumInt(sum), Num::I8(v)) => *sum = sum.wrapping_sub(v as i64),
            (AvgPartialSumFloat(sum), Num::F64(v)) => *sum -= v,
            (AvgPartialSumFloat(sum), Num::F32(v)) => *sum -= v as f64,
            (AvgPartialSumDecimal { sum, overflow, .. }, Num::I128(v)) => {
                accumulate_decimal(sum, overflow, v.wrapping_neg())
            }
            _ => unreachable!("aggregate does not support retraction"),
        }
    }

    /// The current running value (also the checkpointed state).
    pub(crate) fn emit(&self) -> ScalarValue {
        use RunningAgg::*;
        match self {
            OverLag(lag) => lag.value_scalar(lag.current.as_ref()),
            OverStringValue { value, .. } => ScalarValue::Utf8(value.as_deref().map(str::to_owned)),
            OverTimestampValue { value, .. } => {
                ScalarValue::Struct(Arc::new(streamfusion_bridge::timestamp::timestamp_array([
                    *value,
                ])))
            }
            OverI32Value {
                value, data_type, ..
            } => i32_scalar(data_type, *value),
            OverDecimalValue {
                value,
                precision,
                scale,
                ..
            } => ScalarValue::Decimal128(*value, *precision, *scale),
            ZeroSumF32(sum) => ScalarValue::Float32(Some(*sum)),
            ZeroSumF64(sum) => ScalarValue::Float64(Some(*sum)),
            ZeroSumInt { sum, result } => avg_int_scalar(*sum, result),
            SumI64(v) | MinI64(v) | MaxI64(v) | FirstI64(v) | LastI64(v) => ScalarValue::Int64(*v),
            SumI32(v) | MinI32(v) | MaxI32(v) | FirstI32(v) | LastI32(v) => ScalarValue::Int32(*v),
            SumF64(v) | MinF64(v) | MaxF64(v) | FirstF64(v) | LastF64(v) => {
                ScalarValue::Float64(*v)
            }
            SumI16(v) | MinI16(v) | MaxI16(v) | FirstI16(v) | LastI16(v) => ScalarValue::Int16(*v),
            SumI8(v) | MinI8(v) | MaxI8(v) | FirstI8(v) | LastI8(v) => ScalarValue::Int8(*v),
            SumF32(v) | MinF32(v) | MaxF32(v) | FirstF32(v) | LastF32(v) => {
                ScalarValue::Float32(*v)
            }
            Count(c) => ScalarValue::Int64(Some(*c)),
            // Overflow past DECIMAL(38, s) reports NULL, matching Flink's fromBigDecimal.
            SumDecimal {
                sum,
                scale,
                overflow,
            } => ScalarValue::Decimal128((!*overflow).then_some(*sum), 38, *scale),
            // Never folded — MIN/MAX state is the Extremes multiset, which emits via MinMaxKey::scalar.
            MinMaxDecimal { precision, scale } => ScalarValue::Decimal128(None, *precision, *scale),
            MinMaxStr => ScalarValue::Utf8(None),
            MinMaxScalar(dt) => null_scalar(dt),
            TypedExtreme {
                value, data_type, ..
            } => match data_type {
                DataType::Date32 => ScalarValue::Date32(*value),
                DataType::Time32(arrow::datatypes::TimeUnit::Millisecond) => {
                    ScalarValue::Time32Millisecond(*value)
                }
                DataType::Boolean => ScalarValue::Boolean(value.map(|v| v != 0)),
                _ => unreachable!("typed running extreme"),
            },
            MinMaxTimestamp => {
                ScalarValue::Struct(Arc::new(streamfusion_bridge::timestamp::timestamp_array([
                    None,
                ])))
            }
            // The checkpointed state is the raw running sum (typed by state_type, wider than result);
            // the average itself is computed in GroupAggState::emit, where the count (non_null) lives.
            AvgInt { sum, .. } => ScalarValue::Int64(Some(*sum)),
            AvgFloat { sum, .. } => ScalarValue::Float64(Some(*sum)),
            AvgDecimal {
                sum,
                scale,
                overflow,
            } => ScalarValue::Decimal128((!*overflow).then_some(*sum), 38, *scale),
            // The two-phase AVG's local sum partial IS the raw widened sum (the local is a transient
            // bundle — this is its flush emit, never a checkpoint). Only the decimal sum can be NULL
            // (a bundle whose sum overflowed DECIMAL(38, s)).
            AvgPartialSumInt(sum) => ScalarValue::Int64(Some(*sum)),
            AvgPartialSumFloat(sum) => ScalarValue::Float64(Some(*sum)),
            AvgPartialSumDecimal {
                sum,
                scale,
                overflow,
            } => ScalarValue::Decimal128((!*overflow).then_some(*sum), 38, *scale),
        }
    }

    /// The Arrow type of the checkpointed state scalar from {@link #emit}. Equals {@link #result_type}
    /// except for AVG, whose state is the wider running sum (BIGINT / DOUBLE) rather than the result.
    pub(crate) fn state_type(&self) -> DataType {
        use RunningAgg::*;
        match self {
            AvgInt { .. } => DataType::Int64,
            AvgFloat { .. } => DataType::Float64,
            AvgDecimal { scale, .. } => DataType::Decimal128(38, *scale),
            _ => self.result_type(),
        }
    }

    pub(crate) fn result_type(&self) -> DataType {
        use RunningAgg::*;
        match self {
            OverLag(lag) => lag.value_type.clone(),
            OverStringValue { .. } => DataType::Utf8,
            OverTimestampValue { .. } => streamfusion_bridge::timestamp::timestamp_type(),
            OverI32Value { data_type, .. } => data_type.clone(),
            OverDecimalValue {
                precision, scale, ..
            } => DataType::Decimal128(*precision, *scale),
            ZeroSumInt { result, .. } => result.clone(),
            SumI64(_) | MinI64(_) | MaxI64(_) | Count(_) | FirstI64(_) | LastI64(_) => {
                DataType::Int64
            }
            SumI32(_) | MinI32(_) | MaxI32(_) | FirstI32(_) | LastI32(_) => DataType::Int32,
            SumF64(_) | MinF64(_) | MaxF64(_) | FirstF64(_) | LastF64(_) => DataType::Float64,
            SumI16(_) | MinI16(_) | MaxI16(_) | FirstI16(_) | LastI16(_) => DataType::Int16,
            SumI8(_) | MinI8(_) | MaxI8(_) | FirstI8(_) | LastI8(_) => DataType::Int8,
            SumF32(_) | MinF32(_) | MaxF32(_) | FirstF32(_) | LastF32(_) => DataType::Float32,
            SumDecimal { scale, .. } => DataType::Decimal128(38, *scale),
            // Flink's findAvgAggType for DECIMAL(p, s): DECIMAL(38, max(6, s)).
            AvgDecimal { scale, .. } => DataType::Decimal128(38, (*scale).max(6)),
            MinMaxDecimal { precision, scale } => DataType::Decimal128(*precision, *scale),
            MinMaxStr => DataType::Utf8,
            MinMaxScalar(dt) => dt.clone(),
            TypedExtreme { data_type, .. } => data_type.clone(),
            MinMaxTimestamp => streamfusion_bridge::timestamp::timestamp_type(),
            AvgInt { result, .. } | AvgFloat { result, .. } => result.clone(),
            ZeroSumF32(_) => DataType::Float32,
            ZeroSumF64(_) => DataType::Float64,
            AvgPartialSumInt(_) => DataType::Int64,
            AvgPartialSumFloat(_) => DataType::Float64,
            AvgPartialSumDecimal { scale, .. } => DataType::Decimal128(38, *scale),
        }
    }

    pub(crate) fn restore_value(&mut self, scalar: &ScalarValue) {
        use RunningAgg::*;
        match (self, scalar) {
            (
                OverStringValue {
                    value, java_utf16, ..
                },
                ScalarValue::Utf8(saved),
            ) => {
                *value = saved.as_deref().map(Arc::from);
                *java_utf16 = None;
            }
            (OverTimestampValue { value, .. }, ScalarValue::Struct(array)) => {
                *value = (!array.is_null(0)).then(|| {
                    streamfusion_bridge::timestamp::TimestampColumn::try_new(array.as_ref())
                        .expect("OVER timestamp state")
                        .value(0)
                        .expect("OVER timestamp state value")
                });
            }
            (OverI32Value { value, .. }, saved) => {
                *value = match saved {
                    ScalarValue::Date32(v) | ScalarValue::Time32Millisecond(v) => *v,
                    ScalarValue::Boolean(v) => v.map(i32::from),
                    ScalarValue::Null => None,
                    other => panic!("unexpected typed 32-bit OVER state {other:?}"),
                };
            }
            (OverDecimalValue { value, .. }, ScalarValue::Decimal128(saved, _, _)) => {
                *value = *saved
            }
            (ZeroSumF32(sum), ScalarValue::Float32(v)) => {
                *sum = v.filter(|value| *value != 0.0).unwrap_or(0.0);
            }
            (ZeroSumF64(sum), ScalarValue::Float64(v)) => {
                *sum = v.filter(|value| *value != 0.0).unwrap_or(0.0);
            }
            (ZeroSumInt { sum, .. }, ScalarValue::Int8(v)) => *sum = v.unwrap_or(0) as i64,
            (ZeroSumInt { sum, .. }, ScalarValue::Int16(v)) => *sum = v.unwrap_or(0) as i64,
            (ZeroSumInt { sum, .. }, ScalarValue::Int32(v)) => *sum = v.unwrap_or(0) as i64,
            (ZeroSumInt { sum, .. }, ScalarValue::Int64(v)) => *sum = v.unwrap_or(0),
            (AvgPartialSumDecimal { sum, overflow, .. }, ScalarValue::Decimal128(v, _, _)) => {
                *sum = v.unwrap_or(0);
                *overflow = v.is_none();
            }
            (
                TypedExtreme {
                    value, data_type, ..
                },
                scalar,
            ) if scalar.data_type() == *data_type => {
                *value = match scalar {
                    ScalarValue::Date32(v) | ScalarValue::Time32Millisecond(v) => *v,
                    ScalarValue::Boolean(v) => v.map(i32::from),
                    _ => unreachable!("typed running extreme state"),
                };
            }
            (Count(c), ScalarValue::Int64(Some(v))) => *c = *v,
            (
                SumI64(s) | MinI64(s) | MaxI64(s) | FirstI64(s) | LastI64(s),
                ScalarValue::Int64(v),
            ) => *s = *v,
            (
                SumI32(s) | MinI32(s) | MaxI32(s) | FirstI32(s) | LastI32(s),
                ScalarValue::Int32(v),
            ) => *s = *v,
            (
                SumF64(s) | MinF64(s) | MaxF64(s) | FirstF64(s) | LastF64(s),
                ScalarValue::Float64(v),
            ) => *s = *v,
            (
                SumI16(s) | MinI16(s) | MaxI16(s) | FirstI16(s) | LastI16(s),
                ScalarValue::Int16(v),
            ) => *s = *v,
            (SumI8(s) | MinI8(s) | MaxI8(s) | FirstI8(s) | LastI8(s), ScalarValue::Int8(v)) => {
                *s = *v
            }
            (
                SumF32(s) | MinF32(s) | MaxF32(s) | FirstF32(s) | LastF32(s),
                ScalarValue::Float32(v),
            ) => *s = *v,
            // A NULL snapshot value means the running sum had overflowed DECIMAL(38, s).
            (SumDecimal { sum, overflow, .. }, ScalarValue::Decimal128(v, _, _)) => match v {
                Some(x) => {
                    *sum = *x;
                    *overflow = false;
                }
                None => *overflow = true,
            },
            // AVG restores the running sum; the count is restored from the `non_null` column separately.
            (AvgInt { sum, .. }, ScalarValue::Int64(Some(v))) => *sum = *v,
            (AvgDecimal { sum, overflow, .. }, ScalarValue::Decimal128(v, _, _)) => match v {
                Some(x) => {
                    *sum = *x;
                    *overflow = false;
                }
                None => *overflow = true,
            },
            (AvgFloat { sum, .. }, ScalarValue::Float64(Some(v))) => *sum = *v,
            // Constant NULL extrema have a typed result but no running value to restore.
            (
                agg @ (MinMaxStr | MinMaxDecimal { .. } | MinMaxTimestamp | MinMaxScalar(_)),
                value,
            ) if value.is_null() && value.data_type() == agg.state_type() => {}
            _ => panic!("OVER state type mismatch on restore"),
        }
    }
}

/// The exclusive bound for a `DECIMAL(38, _)` magnitude: a value fits iff `|value| < 10^38`.
pub(crate) const DECIMAL128_MAX: i128 = 10i128.pow(38);

/// Adds `delta` to a decimal running sum, latching `overflow` once it no longer fits DECIMAL(38, s)
/// (matching Flink's `fromBigDecimal`, which returns NULL past precision 38). Once overflowed it stays
/// overflowed — the lost magnitude can't be recovered by a later retraction.
pub(crate) fn accumulate_decimal(sum: &mut i128, overflow: &mut bool, delta: i128) {
    if *overflow {
        return;
    }
    match sum.checked_add(delta) {
        Some(t) if t > -DECIMAL128_MAX && t < DECIMAL128_MAX => *sum = t,
        _ => *overflow = true,
    }
}

/// A single OVER value as a typed Arrow scalar of the value column's type (null = no value).
fn i32_scalar(value_type: &DataType, value: Option<i32>) -> ScalarValue {
    match value_type {
        DataType::Date32 => ScalarValue::Date32(value),
        DataType::Time32(arrow::datatypes::TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(value)
        }
        DataType::Boolean => ScalarValue::Boolean(value.map(|v| v != 0)),
        _ => ScalarValue::Int32(value),
    }
}

pub(crate) fn num_to_scalar(value_type: &DataType, num: Option<Num>) -> ScalarValue {
    match (value_type, num) {
        (_, Some(Num::Timestamp(value))) => {
            ScalarValue::Struct(Arc::new(streamfusion_bridge::timestamp::timestamp_array([
                Some(value),
            ])))
        }
        (_, Some(Num::I64(v))) => ScalarValue::Int64(Some(v)),
        (ty, Some(Num::I32(v))) => i32_scalar(ty, Some(v)),
        (_, Some(Num::I16(v))) => ScalarValue::Int16(Some(v)),
        (_, Some(Num::I8(v))) => ScalarValue::Int8(Some(v)),
        (_, Some(Num::F64(v))) => ScalarValue::Float64(Some(v)),
        (_, Some(Num::F32(v))) => ScalarValue::Float32(Some(v)),
        (DataType::Decimal128(precision, scale), Some(Num::I128(value))) => {
            ScalarValue::Decimal128(Some(value), *precision, *scale)
        }
        (DataType::Int64, None) => ScalarValue::Int64(None),
        (DataType::Int32, None) => ScalarValue::Int32(None),
        (
            ty @ (DataType::Date32
            | DataType::Time32(arrow::datatypes::TimeUnit::Millisecond)
            | DataType::Boolean),
            None,
        ) => i32_scalar(ty, None),
        (DataType::Int16, None) => ScalarValue::Int16(None),
        (DataType::Int8, None) => ScalarValue::Int8(None),
        (DataType::Float64, None) => ScalarValue::Float64(None),
        (DataType::Float32, None) => ScalarValue::Float32(None),
        (DataType::Decimal128(precision, scale), None) => {
            ScalarValue::Decimal128(None, *precision, *scale)
        }
        (ty, None) if streamfusion_bridge::timestamp::is_timestamp(ty) => null_scalar(ty),
        (other, _) => panic!("unsupported bounded OVER value type: {other:?}"),
    }
}

/// Reads a typed Arrow scalar back into an OVER value (null → None, skipped by the aggregates).
pub(crate) fn num_from_scalar(scalar: &ScalarValue) -> Option<Num> {
    match scalar {
        ScalarValue::Struct(array)
            if streamfusion_bridge::timestamp::is_timestamp(array.data_type()) =>
        {
            (!array.is_null(0)).then(|| {
                Num::Timestamp(
                    streamfusion_bridge::timestamp::TimestampColumn::try_new(array.as_ref())
                        .expect("OVER timestamp scalar")
                        .value(0)
                        .expect("OVER timestamp scalar value"),
                )
            })
        }
        ScalarValue::Int64(v) => v.map(Num::I64),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) | ScalarValue::Time32Millisecond(v) => {
            v.map(Num::I32)
        }
        ScalarValue::Boolean(v) => v.map(|v| Num::I32(i32::from(v))),
        ScalarValue::Int16(v) => v.map(Num::I16),
        ScalarValue::Int8(v) => v.map(Num::I8),
        ScalarValue::Float64(v) => v.map(Num::F64),
        ScalarValue::Float32(v) => v.map(Num::F32),
        ScalarValue::Decimal128(v, _, _) => v.map(Num::I128),
        other => panic!("unsupported bounded OVER value scalar: {other:?}"),
    }
}

/// Unbox DISTINCT SUM values and historical multiset entries imported into running extrema.
pub(crate) fn distinct_num(value: &ScalarValue) -> Num {
    match value {
        ScalarValue::Int8(Some(v)) => Num::I8(*v),
        ScalarValue::Int16(Some(v)) => Num::I16(*v),
        ScalarValue::Int64(Some(v)) => Num::I64(*v),
        ScalarValue::Int32(Some(v)) => Num::I32(*v),
        ScalarValue::Date32(Some(v)) | ScalarValue::Time32Millisecond(Some(v)) => Num::I32(*v),
        ScalarValue::Boolean(Some(v)) => Num::I32(i32::from(*v)),
        ScalarValue::Float64(Some(v)) => Num::F64(*v),
        ScalarValue::Float32(Some(v)) => Num::F32(*v),
        ScalarValue::Decimal128(Some(v), _, _) => Num::I128(*v),
        other => panic!("unsupported distinct SUM value {other:?}"),
    }
}

/// Flink's signed count, wrapping Java division and narrowing AVG result contract.
pub(crate) fn integer_average(sum: i64, count: i64, result: &DataType) -> ScalarValue {
    if count == 0 {
        null_scalar(result)
    } else {
        avg_int_scalar(sum.wrapping_div(count), result)
    }
}

/// Casts an integer average (`sum / count`, already truncated toward zero in i64) back to the AVG
/// input type — Flink's `cast(div(sum, count), resultType)`.
pub(crate) fn avg_int_scalar(value: i64, result: &DataType) -> ScalarValue {
    match result {
        DataType::Int64 => ScalarValue::Int64(Some(value)),
        DataType::Int32 => ScalarValue::Int32(Some(value as i32)),
        DataType::Int16 => ScalarValue::Int16(Some(value as i16)),
        DataType::Int8 => ScalarValue::Int8(Some(value as i8)),
        other => panic!("unsupported integer AVG result type {other:?}"),
    }
}

/// Casts a floating average back to the AVG input type (FLOAT narrows from the DOUBLE running sum).
pub(crate) fn avg_float_scalar(value: f64, result: &DataType) -> ScalarValue {
    match result {
        DataType::Float64 => ScalarValue::Float64(Some(value)),
        DataType::Float32 => ScalarValue::Float32(Some(value as f32)),
        other => panic!("unsupported float AVG result type {other:?}"),
    }
}

#[cfg(test)]
mod decimal_sum_tests {
    use super::*;

    #[test]
    fn sum_restarts_after_overflow_and_restored_null_in_both_directions() {
        let datatype = DataType::Decimal128(38, 3);
        let mut sum = RunningAgg::new(0, &datatype);
        let max = DECIMAL128_MAX - 1;
        sum.fold(Num::I128(max));
        sum.fold(Num::I128(max));
        assert_eq!(sum.emit(), ScalarValue::Decimal128(None, 38, 3));
        sum.fold(Num::I128(1000));
        assert_eq!(sum.emit(), ScalarValue::Decimal128(Some(1000), 38, 3));
        sum.restore_value(&ScalarValue::Decimal128(None, 38, 3));
        sum.retract(Num::I128(2000));
        assert_eq!(sum.emit(), ScalarValue::Decimal128(Some(-2000), 38, 3));
        sum.fold(Num::I128(-max));
        assert_eq!(sum.emit(), ScalarValue::Decimal128(None, 38, 3));
        sum.fold(Num::I128(3000));
        assert_eq!(sum.emit(), ScalarValue::Decimal128(Some(3000), 38, 3));
    }
}

#[cfg(test)]
mod avg_tests {
    use super::*;

    #[test]
    fn floating_average_merges_partials_in_host_order() {
        for aggregate in [WindowAggregate::FloatAvg, WindowAggregate::DoubleAvg] {
            let mut avg = aggregate.create_accumulator();
            avg.merge_batch(&[
                Arc::new(arrow::array::Float64Array::from(vec![2_f64.powi(54)])),
                Arc::new(Int64Array::from(vec![1])),
            ])
            .unwrap();
            avg.merge_batch(&[
                Arc::new(arrow::array::Float64Array::from(vec![-2_f64.powi(54), 1.0])),
                Arc::new(Int64Array::from(vec![-1, 1])),
            ])
            .unwrap();
            assert_eq!(
                avg.state().unwrap(),
                vec![ScalarValue::Float64(Some(1.0)), ScalarValue::Int64(Some(1))]
            );
        }
    }

    #[test]
    fn floating_average_restores_nan_from_a_zero_count_partial() {
        for (datatype, aggregate) in [
            (DataType::Float32, WindowAggregate::FloatAvg),
            (DataType::Float64, WindowAggregate::DoubleAvg),
        ] {
            let values = |values: Vec<f64>| {
                arrow::compute::cast(&arrow::array::Float64Array::from(values), &datatype).unwrap()
            };
            let mut avg = aggregate.create_accumulator();
            avg.update_batch(&[
                values(vec![f64::INFINITY, f64::INFINITY]),
                Arc::new(Int8Array::from(vec![0, 3])),
            ])
            .unwrap();
            assert!(avg.evaluate().unwrap().is_null());
            let states = avg
                .state()
                .unwrap()
                .into_iter()
                .map(|value| value.to_array_of_size(1).unwrap())
                .collect::<Vec<_>>();
            let mut restored = aggregate.create_accumulator();
            restored.merge_batch(&states).unwrap();
            restored.update_batch(&[values(vec![3.0])]).unwrap();
            match restored.evaluate().unwrap() {
                ScalarValue::Float32(Some(value)) => assert!(value.is_nan()),
                ScalarValue::Float64(Some(value)) => assert!(value.is_nan()),
                other => panic!("expected NaN, got {other:?}"),
            }
        }
    }

    #[test]
    fn floating_average_restores_zero_count_partial_and_retracts_after_restore() {
        for (datatype, aggregate) in [
            (DataType::Float32, WindowAggregate::FloatAvg),
            (DataType::Float64, WindowAggregate::DoubleAvg),
        ] {
            let values = |values: Vec<Option<f64>>| {
                arrow::compute::cast(&arrow::array::Float64Array::from(values), &datatype).unwrap()
            };
            let mut avg = aggregate.create_accumulator();
            avg.update_batch(&[
                values(vec![Some(2.0), Some(1.0), None]),
                Arc::new(Int8Array::from(vec![0, 1, 3])),
            ])
            .unwrap();
            assert!(avg.evaluate().unwrap().is_null());
            let states = avg
                .state()
                .unwrap()
                .into_iter()
                .map(|value| value.to_array_of_size(1).unwrap())
                .collect::<Vec<_>>();
            let mut restored = aggregate.create_accumulator();
            restored.merge_batch(&states).unwrap();
            restored
                .update_batch(&[values(vec![Some(3.0)]), Arc::new(Int8Array::from(vec![2]))])
                .unwrap();
            assert_eq!(
                restored.evaluate().unwrap(),
                ScalarValue::try_from_array(&values(vec![Some(4.0)]), 0).unwrap()
            );
            restored
                .update_batch(&[
                    values(vec![Some(1.0), Some(3.0)]),
                    Arc::new(Int8Array::from(vec![3, 3])),
                ])
                .unwrap();
            match restored.evaluate().unwrap() {
                ScalarValue::Float32(Some(value)) => {
                    assert_eq!(value.to_bits(), (-0.0_f32).to_bits())
                }
                ScalarValue::Float64(Some(value)) => {
                    assert_eq!(value.to_bits(), (-0.0_f64).to_bits())
                }
                other => panic!("expected negative zero, got {other:?}"),
            }
        }
    }

    #[test]
    fn signed_integer_average_restores_null_and_negative_counts_at_every_width() {
        for datatype in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ] {
            let values = |values: Vec<Option<i64>>| {
                arrow::compute::cast(&Int64Array::from(values), &datatype).unwrap()
            };
            let result =
                |value: Option<i64>| ScalarValue::try_from_array(&values(vec![value]), 0).unwrap();
            let mut avg = IntegerAvgAccumulator::new(datatype.clone());
            avg.update_batch(&[
                values(vec![Some(10), Some(11), None]),
                Arc::new(Int8Array::from(vec![0, 0, 3])),
            ])
            .unwrap();
            assert_eq!(avg.evaluate().unwrap(), result(Some(10)));
            let states = avg
                .state()
                .unwrap()
                .into_iter()
                .map(|value| value.to_array_of_size(1).unwrap())
                .collect::<Vec<_>>();
            let mut restored = IntegerAvgAccumulator::new(datatype.clone());
            restored.merge_batch(&states).unwrap();
            for (value, kind, expected) in [(10, 1, Some(11)), (11, 3, None), (3, 3, Some(3))] {
                restored
                    .update_batch(&[
                        values(vec![Some(value)]),
                        Arc::new(Int8Array::from(vec![kind])),
                    ])
                    .unwrap();
                assert_eq!(restored.evaluate().unwrap(), result(expected));
            }
            assert_eq!(
                restored.state().unwrap(),
                vec![ScalarValue::Int64(Some(-3)), ScalarValue::Int64(Some(-1)),]
            );
        }
    }

    #[test]
    fn running_and_window_integer_average_share_null_retraction_and_restore_contracts() {
        for datatype in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ] {
            let mut window = IntegerAvgAccumulator::new(datatype.clone());
            let mut running = RunningAgg::new(4, &datatype);
            let mut count = 0_i64;
            for (value, kind, expected) in [
                (Some(10), 0, Some(10)),
                (None, 0, Some(10)),
                (Some(11), 0, Some(10)),
                (Some(10), 1, Some(11)),
                (Some(11), 3, None),
                (Some(3), 3, Some(3)),
                (Some(3), 0, None),
            ] {
                let values =
                    arrow::compute::cast(&Int64Array::from(vec![value]), &datatype).unwrap();
                window
                    .update_batch(&[values.clone(), Arc::new(Int8Array::from(vec![kind]))])
                    .unwrap();
                if value.is_some() {
                    let number = distinct_num(&ScalarValue::try_from_array(&values, 0).unwrap());
                    if matches!(kind, 1 | 3) {
                        running.retract(number);
                        count = count.wrapping_sub(1);
                    } else {
                        running.fold(number);
                        count = count.wrapping_add(1);
                    }
                }
                let expected_array =
                    arrow::compute::cast(&Int64Array::from(vec![expected]), &datatype).unwrap();
                let expected = ScalarValue::try_from_array(&expected_array, 0).unwrap();
                assert_eq!(window.evaluate().unwrap(), expected);
                assert_eq!(
                    crate::group_agg::emit_running(&running, count, &datatype),
                    expected
                );
                let state = window.state().unwrap();
                assert_eq!(state, vec![running.emit(), ScalarValue::Int64(Some(count))]);
                let arrays = state
                    .iter()
                    .map(ScalarValue::to_array)
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                let mut restored = IntegerAvgAccumulator::new(datatype.clone());
                restored.merge_batch(&arrays).unwrap();
                assert_eq!(restored.evaluate().unwrap(), expected);
                window = restored;
                let mut restored = RunningAgg::new(4, &datatype);
                restored.restore_value(&state[0]);
                assert_eq!(
                    crate::group_agg::emit_running(&restored, count, &datatype),
                    expected
                );
                running = restored;
            }
        }
    }

    #[test]
    fn negative_average_division_keeps_java_long_overflow() {
        let mut avg = IntegerAvgAccumulator::new(DataType::Int64);
        avg.update_batch(&[
            Arc::new(Int64Array::from(vec![i64::MIN])),
            Arc::new(Int8Array::from(vec![3])),
        ])
        .unwrap();
        assert_eq!(avg.evaluate().unwrap(), ScalarValue::Int64(Some(i64::MIN)));
        let mut running = RunningAgg::new(4, &DataType::Int64);
        running.retract(Num::I64(i64::MIN));
        assert_eq!(
            crate::group_agg::emit_running(&running, -1, &DataType::Int64),
            ScalarValue::Int64(Some(i64::MIN))
        );
    }

    #[test]
    fn retained_count_uses_java_wrapping_arithmetic_on_both_edges() {
        let mut count = RunningAgg::Count(i64::MAX);
        count.fold(Num::I64(0));
        assert_eq!(count.emit(), ScalarValue::Int64(Some(i64::MIN)));
        count.retract(Num::I64(0));
        assert_eq!(count.emit(), ScalarValue::Int64(Some(i64::MAX)));
    }
}
