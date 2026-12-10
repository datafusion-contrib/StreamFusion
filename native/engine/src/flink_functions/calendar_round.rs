use super::calendar::{self, CalendarOffsets, RoundUnit};
use arrow::array::{Array, ArrayRef, BooleanArray, Date32Array};
use arrow::datatypes::DataType;
use datafusion::common::{exec_err, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;
use streamfusion_bridge::timestamp::{
    is_timestamp, timestamp_array, timestamp_type, TimestampColumn, TimestampValue,
};

pub(super) fn function() -> ScalarUDF {
    ScalarUDF::new_from_impl(CalendarRound {
        signature: Signature::any(3, Volatility::Immutable),
    })
}
#[derive(Debug, PartialEq, Eq, Hash)]
struct CalendarRound {
    signature: Signature,
}
impl ScalarUDFImpl for CalendarRound {
    fn name(&self) -> &str {
        "flink_calendar_round"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types.first() {
            Some(DataType::Date32) => Ok(DataType::Date32),
            Some(t) if is_timestamp(t) => Ok(timestamp_type()),
            _ => exec_err!("Calendar rounding requires DATE or plain TIMESTAMP"),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions::utils::make_scalar_function(round, vec![])(&args.args)
    }
}
fn round(arrays: &[ArrayRef]) -> Result<ArrayRef> {
    let years = arrays[1].as_any().downcast_ref::<BooleanArray>().unwrap();
    let ceilings = arrays[2].as_any().downcast_ref::<BooleanArray>().unwrap();
    let dates = arrays[0].as_any().downcast_ref::<Date32Array>();
    let timestamps = if dates.is_none() {
        Some(TimestampColumn::try_new(arrays[0].as_ref())?)
    } else {
        None
    };
    let result = (0..arrays[0].len())
        .map(|row| {
            if arrays.iter().any(|a| a.is_null(row)) {
                return Ok(None);
            }
            let days = if let Some(dates) = dates {
                dates.value(row)
            } else {
                (timestamps.as_ref().unwrap().value(row)?.millis() / 86_400_000) as i32
            };
            let unit = if years.value(row) {
                RoundUnit::Year
            } else {
                RoundUnit::Month
            };
            Ok(Some(calendar::round_date(days, unit, ceilings.value(row))))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(if dates.is_some() {
        Arc::new(Date32Array::from(result))
    } else {
        Arc::new(timestamp_array(result.into_iter().map(|d| {
            d.map(|d| TimestampValue::from_millis(i64::from(d) * 86_400_000))
        })))
    })
}

const DAY_MILLIS: i64 = 86_400_000;

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum ZonedUnit {
    FixedWidth(i64),
    Calendar(RoundUnit),
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ZonedRound {
    offsets: CalendarOffsets,
    unit: ZonedUnit,
    ceiling: bool,
    signature: Signature,
}

pub(crate) fn zoned(encoded: &str) -> Result<ScalarUDF> {
    let (operation, rest) = encoded.split_once('|').ok_or_else(invalid_zoned_round)?;
    let (unit, history) = rest.split_once('|').ok_or_else(invalid_zoned_round)?;
    let ceiling = match operation {
        "CEIL" => true,
        "FLOOR" => false,
        _ => return Err(invalid_zoned_round()),
    };
    let unit = match unit {
        "MILLISECOND" => ZonedUnit::FixedWidth(1),
        "SECOND" => ZonedUnit::FixedWidth(1_000),
        "MINUTE" => ZonedUnit::FixedWidth(60_000),
        "HOUR" => ZonedUnit::FixedWidth(3_600_000),
        "DAY" => ZonedUnit::FixedWidth(DAY_MILLIS),
        "WEEK" => ZonedUnit::Calendar(RoundUnit::Week),
        "MONTH" => ZonedUnit::Calendar(RoundUnit::Month),
        "QUARTER" => ZonedUnit::Calendar(RoundUnit::Quarter),
        "YEAR" => ZonedUnit::Calendar(RoundUnit::Year),
        "DECADE" => ZonedUnit::Calendar(RoundUnit::Decade),
        "CENTURY" => ZonedUnit::Calendar(RoundUnit::Century),
        "MILLENNIUM" => ZonedUnit::Calendar(RoundUnit::Millennium),
        _ => return Err(invalid_zoned_round()),
    };
    Ok(ScalarUDF::new_from_impl(ZonedRound {
        offsets: CalendarOffsets::decode(history)?,
        unit,
        ceiling,
        signature: Signature::any(1, Volatility::Immutable),
    }))
}

fn invalid_zoned_round() -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::Plan("invalid time-zone rounding expression".into())
}

impl ScalarUDFImpl for ZonedRound {
    fn name(&self) -> &str {
        "flink_zoned_round"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        if matches!(types, [ty] if is_timestamp(ty)) {
            Ok(timestamp_type())
        } else {
            exec_err!("Time-zone rounding requires one TIMESTAMP")
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions::utils::make_scalar_function(
            |arrays: &[ArrayRef]| {
                let millis = super::map_timestamp_millis(&arrays[0], |value| self.round(value))?;
                Ok(Arc::new(timestamp_array(
                    millis
                        .iter()
                        .map(|value| value.map(TimestampValue::from_millis)),
                )) as ArrayRef)
            },
            vec![],
        )(&args.args)
    }
}

impl ZonedRound {
    fn round(&self, millis: i64) -> i64 {
        // Flink uses the input instant's offset in both directions, even when a DST boundary
        // lies between that instant and the rounded local time.
        let offset = self.offsets.offset(millis);
        let local = millis.wrapping_add(offset);
        let rounded = match self.unit {
            ZonedUnit::FixedWidth(width) => {
                let remainder = local % width;
                let base = local.wrapping_sub(remainder);
                if self.ceiling && remainder > 0 {
                    base.wrapping_add(width)
                } else if !self.ceiling && remainder < 0 {
                    base.wrapping_sub(width)
                } else {
                    base
                }
            }
            ZonedUnit::Calendar(unit) => {
                i64::from(calendar::round_date(
                    (local / DAY_MILLIS) as i32,
                    unit,
                    self.ceiling,
                )) * DAY_MILLIS
            }
        };
        rounded.wrapping_sub(offset)
    }
}
