use super::{OrdF64, MULTISET_ENTRY_BYTES};
use arrow::array::{
    Array, ArrayRef, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, StructArray,
};
use arrow::datatypes::DataType;
use datafusion::common::{exec_datafusion_err, DataFusionError, Result, ScalarValue};
use std::collections::{btree_map::Entry, BTreeMap};
use std::iter::Peekable;
use streamfusion_bridge::bridge::FlinkException;

pub(super) fn is_percentile(kind: i64) -> bool {
    use crate::expression_protocol::group_aggregate_kind::{PERCENTILE, PERCENTILE_ARRAY};
    matches!(kind, PERCENTILE | PERCENTILE_ARRAY)
}

pub(super) struct Arguments<'a> {
    pub(super) value_type: &'a DataType,
    pub(super) fractions: &'a ArrayRef,
    pub(super) frequency: Option<&'a ArrayRef>,
}

impl Arguments<'_> {
    pub(super) fn percentages(&self, row: usize) -> Result<Vec<f64>> {
        let missing =
            || DataFusionError::External(Box::new(FlinkException::null_pointer(String::new())));
        if self.fractions.is_null(row) {
            return Err(missing());
        }
        if let Some(single) = self.fractions.as_any().downcast_ref::<Float64Array>() {
            return Ok(vec![single.value(row)]);
        }
        let list = datafusion::common::cast::as_list_array(self.fractions)?;
        let carrier = crate::flink_key::represented_element(list.values().data_type()).then(|| {
            list.values()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
        });
        let values = datafusion::common::cast::as_float64_array(
            carrier.map_or_else(|| list.values(), |carrier| carrier.column(0)),
        )?;
        let offsets = list.value_offsets();
        (offsets[row] as usize..offsets[row + 1] as usize)
            .map(|index| {
                (values.is_valid(index) && carrier.is_none_or(|carrier| carrier.is_valid(index)))
                    .then(|| values.value(index))
                    .ok_or_else(missing)
            })
            .collect()
    }

    pub(super) fn frequency(&self, row: usize) -> i64 {
        let Some(frequency) = self.frequency else {
            return 1;
        };
        if frequency.is_null(row) {
            return 0;
        }
        let input = frequency.as_any();
        match frequency.data_type() {
            DataType::Int8 => i64::from(input.downcast_ref::<Int8Array>().unwrap().value(row)),
            DataType::Int16 => i64::from(input.downcast_ref::<Int16Array>().unwrap().value(row)),
            DataType::Int32 => i64::from(input.downcast_ref::<Int32Array>().unwrap().value(row)),
            DataType::Int64 => input.downcast_ref::<Int64Array>().unwrap().value(row),
            ty => unreachable!("validated PERCENTILE frequency is {ty}"),
        }
    }
}

pub(super) fn to_double(value: crate::Num, data_type: &DataType) -> f64 {
    use crate::Num;
    match value {
        Num::I8(value) => f64::from(value),
        Num::I16(value) => f64::from(value),
        Num::I32(value) => f64::from(value),
        Num::I64(value) => value as f64,
        Num::F32(value) => f64::from(value),
        Num::F64(value) => value,
        Num::I128(value) => {
            let DataType::Decimal128(precision, scale) = *data_type else {
                unreachable!("PERCENTILE decimal input")
            };
            crate::flink_functions::decimal_float::decimal_double(value, precision, scale)
        }
        Num::Timestamp(_) => unreachable!("validated PERCENTILE numeric input"),
    }
}

/// The released Flink aggregate stores the first percentage argument and a signed map of
/// double-valued observations. Keeping the map ordered removes the sort on each changelog emit.
#[derive(Clone, Default)]
pub(crate) struct PercentileState {
    percentages: Option<Vec<f64>>,
    observations: BTreeMap<OrdF64, i64>,
    total: i64,
}

pub(super) fn result_type(array: bool) -> DataType {
    if array {
        DataType::List(arrow::datatypes::Field::new_list_field(DataType::Float64, true).into())
    } else {
        DataType::Float64
    }
}

struct RankCursor<'a> {
    observations: Peekable<std::collections::btree_map::Iter<'a, OrdF64, i64>>,
    value: f64,
    cumulative: i64,
}

impl<'a> RankCursor<'a> {
    fn start(values: &'a BTreeMap<OrdF64, i64>) -> Result<Self> {
        let mut observations = values.iter().peekable();
        let (&value, &cumulative) = observations.next().ok_or_else(invalid_rank)?;
        Ok(Self {
            observations,
            value: value.0,
            cumulative,
        })
    }

    fn evaluate(&mut self, position: f64) -> Result<f64> {
        let lower = position.floor() as i64;
        let upper = position.ceil() as i64;
        while self.cumulative < lower {
            let (&value, &count) = self.observations.next().ok_or_else(invalid_rank)?;
            self.value = value.0;
            self.cumulative = self.cumulative.wrapping_add(count);
        }
        if self.cumulative >= upper {
            Ok(self.value)
        } else {
            let (&next, _) = self.observations.peek().copied().ok_or_else(invalid_rank)?;
            Ok((upper as f64 - position) * self.value + (position - lower as f64) * next.0)
        }
    }
}

fn invalid_rank() -> DataFusionError {
    DataFusionError::External(Box::new(FlinkException::index_out_of_bounds()))
}

impl PercentileState {
    pub(super) fn needs_percentages(&self, retract: bool) -> bool {
        !retract && self.percentages.is_none()
    }

    pub(super) fn set_percentages(&mut self, percentages: Vec<f64>) -> Result<()> {
        for &value in &percentages {
            // Flink checks ordered comparisons. A NaN passes this particular check.
            if value < 0.0 || value > 1.0 {
                let mut formatted = Vec::new();
                streamfusion_bridge::jdk_double::jdk_double_to_string(value, &mut formatted);
                let formatted = String::from_utf8(formatted).expect("Java double formatting");
                return Err(DataFusionError::External(Box::new(FlinkException::illegal_argument(
                    format!("Percentage of PERCENTILE should be between [0.0, 1.0], but was '{formatted}'."),
                ))));
            }
        }
        self.percentages = Some(percentages);
        Ok(())
    }

    pub(super) fn update(&mut self, value: Option<f64>, frequency: i64, retract: bool) -> bool {
        let Some(value) = value else { return false };
        if frequency <= 0 {
            return false;
        }
        let delta = if retract { -frequency } else { frequency };
        match self.observations.entry(OrdF64::new(value)) {
            Entry::Occupied(mut entry) => {
                let updated = entry.get().wrapping_add(delta);
                if updated == 0 {
                    entry.remove();
                } else {
                    *entry.get_mut() = updated;
                }
            }
            Entry::Vacant(entry) => {
                entry.insert(delta);
            }
        }
        self.total = self.total.wrapping_add(delta);
        true
    }

    fn evaluate(&self) -> Result<Option<Vec<f64>>> {
        if self.total <= 0 {
            return Ok(None);
        }
        let Some(percentages) = self
            .percentages
            .as_ref()
            .filter(|values| !values.is_empty())
        else {
            return Ok(None);
        };
        let mut requested = percentages
            .iter()
            .copied()
            .enumerate()
            .map(|(index, percentage)| (OrdF64::new(self.position(percentage)), index))
            .collect::<Vec<_>>();
        requested.sort_unstable_by_key(|(value, _)| *value);
        let mut result = vec![0.0; requested.len()];
        let mut cursor = RankCursor::start(&self.observations)?;
        for (position, index) in requested {
            result[index] = cursor.evaluate(position.0)?;
        }
        Ok(Some(result))
    }

    fn position(&self, percentage: f64) -> f64 {
        percentage * (self.total - 1) as f64 + 1.0
    }

    pub(super) fn emit(&self, array: bool) -> Result<ScalarValue> {
        Ok(if array {
            match self.evaluate()? {
                Some(result) => ScalarValue::List(ScalarValue::new_list(
                    &result
                        .into_iter()
                        .map(|value| ScalarValue::Float64(Some(value)))
                        .collect::<Vec<_>>(),
                    &DataType::Float64,
                    true,
                )),
                None => ScalarValue::new_null_list(DataType::Float64, true, 1),
            }
        } else {
            let percentage = self.percentages.as_ref().and_then(|values| values.first());
            ScalarValue::Float64(match percentage {
                Some(&value) if self.total > 0 => {
                    Some(RankCursor::start(&self.observations)?.evaluate(self.position(value))?)
                }
                _ => None,
            })
        })
    }

    pub(super) fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.observations.len() * MULTISET_ENTRY_BYTES
            + self.percentages.as_ref().map_or(0, |p| p.capacity() * 8)
    }

    pub(super) fn snapshot(&self) -> ScalarValue {
        let mut state = Vec::new();
        let count = self.percentages.as_ref().map_or(-1, |p| p.len() as i64);
        state.extend_from_slice(&count.to_le_bytes());
        for percentage in self.percentages.iter().flatten() {
            state.extend_from_slice(&percentage.to_le_bytes());
        }
        for (value, count) in &self.observations {
            state.extend_from_slice(&value.0.to_le_bytes());
            state.extend_from_slice(&count.to_le_bytes());
        }
        ScalarValue::Binary(Some(state))
    }

    pub(super) fn restore(&mut self, scalar: ScalarValue) -> Result<()> {
        let ScalarValue::Binary(Some(bytes)) = scalar else {
            return Err(exec_datafusion_err!("Missing native PERCENTILE state"));
        };
        let invalid = || exec_datafusion_err!("Invalid native PERCENTILE state");
        let (length, bytes) = bytes.split_first_chunk::<8>().ok_or_else(invalid)?;
        let length = i64::from_le_bytes(*length);
        if length < -1 || length.max(0) as usize > bytes.len() / 8 {
            return Err(invalid());
        }
        let (fractions, observations) = bytes.split_at(length.max(0) as usize * 8);
        if observations.len() % 16 != 0 {
            return Err(invalid());
        }
        let mut restored = Self::default();
        if length >= 0 {
            restored.set_percentages(
                fractions
                    .chunks_exact(8)
                    .map(|p| f64::from_le_bytes(p.try_into().unwrap()))
                    .collect(),
            )?;
        }
        for observation in observations.chunks_exact(16) {
            let value = OrdF64::new(f64::from_le_bytes(observation[..8].try_into().unwrap()));
            let count = i64::from_le_bytes(observation[8..].try_into().unwrap());
            if count == 0 || restored.observations.insert(value, count).is_some() {
                return Err(invalid());
            }
            restored.total = restored.total.wrapping_add(count);
        }
        *self = restored;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_interpolation_retractions_and_restore() {
        let mut state = PercentileState::default();
        state
            .set_percentages(vec![0.75, 0.0, 0.5, 1.0, 0.5])
            .unwrap();
        assert_eq!(state.evaluate().unwrap(), None);
        assert!(state.update(Some(1.0), 1, false));
        assert!(state.update(Some(9.0), 2, false));
        assert!(state.update(Some(13.0), 1, false));
        assert!(!state.update(Some(200.0), 0, false));
        assert!(!state.update(None, 9, false));
        assert_eq!(
            state.evaluate().unwrap(),
            Some(vec![10.0, 1.0, 9.0, 13.0, 9.0])
        );
        let mut restored = PercentileState::default();
        restored.restore(state.snapshot()).unwrap();
        assert!(restored.update(Some(9.0), 2, true));
        assert_eq!(
            restored.evaluate().unwrap(),
            Some(vec![10.0, 1.0, 7.0, 13.0, 7.0])
        );
        assert!(restored.update(Some(1.0), 1, true));
        assert!(restored.update(Some(13.0), 1, true));
        assert_eq!(restored.evaluate().unwrap(), None);
    }
}
