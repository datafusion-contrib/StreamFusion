use arrow::array::{Array, ArrayRef, Float32Array, Float64Array};
use arrow::compute::cast;
use arrow::datatypes::DataType;
use datafusion::common::{
    cast::{as_float32_array, as_float64_array, as_int32_array},
    DataFusionError, Result,
};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use std::fmt::Write;
use std::sync::Arc;
use streamfusion_bridge::jdk_double::jdk_double_decimal_parts;
use streamfusion_bridge::FlinkException;

const POWERS_OF_TEN: [i128; 39] = {
    let mut powers = [1; 39];
    let mut position = 1;
    while position < powers.len() {
        powers[position] = powers[position - 1] * 10;
        position += 1;
    }
    powers
};

fn round_coefficient(coefficient: i128, digits: i32) -> i128 {
    if let Some(&divisor) = POWERS_OF_TEN.get(digits as usize) {
        (coefficient.abs() + divisor / 2) / divisor * coefficient.signum()
    } else {
        0
    }
}

fn decimal_text(coefficient: i128, scale: i32, buffer: &mut String) -> &str {
    buffer.clear();
    write!(buffer, "{coefficient}e{}", -scale).expect("writing rounded decimal to String");
    buffer
}

fn decimal_double(coefficient: i128, scale: i32, buffer: &mut String) -> f64 {
    if coefficient == 0 || scale == 0 {
        return coefficient as f64;
    }
    // Both operands are exactly representable through 2^53 and 10^22 respectively.
    // One IEEE multiply or divide rounds the decimal result directly to double.
    if coefficient.unsigned_abs() <= 1 << 53 && scale.unsigned_abs() <= 22 {
        let power = POWERS_OF_TEN[scale.unsigned_abs() as usize] as f64;
        return if scale > 0 {
            coefficient as f64 / power
        } else {
            coefficient as f64 * power
        };
    }
    decimal_text(coefficient, scale, buffer)
        .parse()
        .expect("valid rounded decimal")
}

fn decimal_float(coefficient: i128, scale: i32, buffer: &mut String) -> f32 {
    let rounded = decimal_double(coefficient, scale, buffer);
    let lower = rounded.next_down() as f32;
    let upper = rounded.next_up() as f32;
    if lower.to_bits() == upper.to_bits() {
        return lower;
    }
    decimal_text(coefficient, scale, buffer)
        .parse()
        .expect("valid rounded decimal")
}

fn bounded_coefficient(value: f64, position: i32, truncate: bool) -> Option<(i128, i32)> {
    if !value.is_finite() || truncate && value.abs() >= 1e19 {
        return None;
    }
    let scale = if truncate { position.min(18) } else { position };
    if scale.unsigned_abs() > 22 {
        return None;
    }
    let factor = POWERS_OF_TEN[scale.unsigned_abs() as usize] as f64;
    // A round-tripping BigDecimal lies between the adjacent doubles. Flink
    // TRUNCATE first rounds to scale 18, which can shift it by half a unit.
    let mut lower = value.next_down();
    let mut upper = value.next_up();
    if truncate {
        lower = (lower - 0.5e-18).next_down();
        upper = (upper + 0.5e-18).next_up();
    }
    let rescale = |value: f64| {
        if scale < 0 {
            value / factor
        } else {
            value * factor
        }
    };
    let lower = rescale(lower).next_down();
    let upper = rescale(upper).next_up();
    if lower.abs().max(upper.abs()) >= (1_u64 << 52) as f64 {
        return None;
    }
    let rounding = if truncate { f64::trunc } else { f64::round };
    let lower = rounding(lower);
    (lower == rounding(upper)).then_some((lower as i128, scale))
}

pub(crate) fn function(position: Option<i32>, truncate: bool, enhanced_npe: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(FloatingRound::new(position, truncate, enhanced_npe))
}

pub(crate) fn certified(
    args: &[ArrayRef],
    truncate: bool,
    enhanced_npe: bool,
) -> Option<Result<ArrayRef>> {
    let [input, position] = args else {
        return None;
    };
    let positions = as_int32_array(position).ok()?;
    let upper = if truncate {
        i32::MAX
    } else {
        i32::from(i16::MAX)
    };
    let range = i32::from(i16::MIN)..=upper;
    // Keep Flink's BigDecimal scale-overflow and large-power behavior outside
    // the proven domain. An independent NULL value never evaluates the helper.
    if positions
        .iter()
        .enumerate()
        .any(|(row, position)| input.is_valid(row) && position.is_some_and(|p| !range.contains(&p)))
    {
        return None;
    }
    Some(FloatingRound::new(None, truncate, enhanced_npe).evaluate_array(args))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct FloatingRound {
    signature: Signature,
    position: Option<i32>,
    truncate: bool,
    enhanced_npe: bool,
}

impl FloatingRound {
    fn new(position: Option<i32>, truncate: bool, enhanced_npe: bool) -> Self {
        Self {
            signature: Signature::any(
                if position.is_some() { 1 } else { 2 },
                Volatility::Immutable,
            ),
            position,
            truncate,
            enhanced_npe,
        }
    }

    fn evaluate<T>(
        &self,
        value: f64,
        position: i32,
        buffer: &mut String,
        original: T,
        from_decimal: impl FnOnce(i128, i32, &mut String) -> T,
        from_double: impl FnOnce(f64) -> T,
    ) -> Result<T> {
        if let Some((coefficient, scale)) = bounded_coefficient(value, position, self.truncate) {
            return Ok(if self.truncate {
                from_double(decimal_double(coefficient, scale, buffer))
            } else {
                from_decimal(coefficient, scale, buffer)
            });
        }
        // The released FLOAT helpers widen to double before BigDecimal.valueOf.
        let (coefficient, scale) = jdk_double_decimal_parts(value)
            .ok_or_else(|| super::floating_text::nonfinite_decimal(value))?;
        if self.truncate {
            let value = if scale > 18 {
                Some(round_coefficient(coefficient, scale - 18))
            } else {
                POWERS_OF_TEN.get((18 - scale) as usize)
                    .and_then(|factor| coefficient.checked_mul(*factor))
            }
                .filter(|value| value.unsigned_abs() < POWERS_OF_TEN[38] as u128)
                .ok_or_else(|| {
                    let message = if self.enhanced_npe {
                        "Cannot invoke \"org.apache.flink.table.data.DecimalData.scale()\" because \"b0\" is null".into()
                    } else {
                        String::new()
                    };
                    DataFusionError::External(Box::new(FlinkException::null_pointer(message)))
                })?;
            let target_scale = position.min(18);
            let digits = 18 - target_scale;
            let unscaled = POWERS_OF_TEN
                .get(digits as usize)
                .map_or(0, |divisor| value / divisor);
            // TRUNCATE returns DecimalData.doubleValue before narrowing to FLOAT.
            return Ok(from_double(decimal_double(unscaled, target_scale, buffer)));
        }

        if coefficient == 0 {
            return Ok(from_double(0.0));
        }
        let digits = scale - position;
        if digits <= 0 {
            return Ok(original);
        }
        Ok(from_decimal(
            round_coefficient(coefficient, digits),
            position,
            buffer,
        ))
    }

    fn evaluate_array(&self, args: &[ArrayRef]) -> Result<ArrayRef> {
        let input = &args[0];
        let position_array = args
            .get(1)
            .map(|arg| cast(arg, &DataType::Int32))
            .transpose()?;
        let positions = position_array.as_deref().map(as_int32_array).transpose()?;
        let position = |row| match positions {
            Some(positions) if !positions.is_null(row) => Some(positions.value(row)),
            Some(_) => None,
            None => self.position,
        };
        let mut buffer = String::with_capacity(48);
        if input.data_type() == &DataType::Float32 {
            let output = as_float32_array(input)?
                .iter()
                .enumerate()
                .map(|(row, value)| {
                    value
                        .zip(position(row))
                        .map(|(value, position)| {
                            self.evaluate(
                                value as f64,
                                position,
                                &mut buffer,
                                value,
                                decimal_float,
                                |value| value as f32,
                            )
                        })
                        .transpose()
                })
                .collect::<Result<Float32Array>>()?;
            Ok(Arc::new(output))
        } else {
            let output = as_float64_array(input)?
                .iter()
                .enumerate()
                .map(|(row, value)| {
                    value
                        .zip(position(row))
                        .map(|(value, position)| {
                            self.evaluate(
                                value,
                                position,
                                &mut buffer,
                                value,
                                decimal_double,
                                |value| value,
                            )
                        })
                        .transpose()
                })
                .collect::<Result<Float64Array>>()?;
            Ok(Arc::new(output))
        }
    }
}

impl ScalarUDFImpl for FloatingRound {
    fn name(&self) -> &str {
        if self.truncate {
            "flink_truncate_floating"
        } else {
            "flink_round_floating"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions::utils::make_scalar_function(|args| self.evaluate_array(args), vec![])(
            &args.args,
        )
    }
}

#[cfg(test)]
#[test]
fn certified_scales_admit_integer_columns_and_preserve_unverified_scales() {
    use arrow::array::Int32Array;

    let input: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.675), None, Some(-1.125)]));
    let positions: ArrayRef = Arc::new(Int32Array::from(vec![2, i32::MIN, 2]));
    let output = certified(&[input, positions], false, false)
        .unwrap()
        .unwrap();
    assert_eq!(
        output.as_ref(),
        &Float64Array::from(vec![Some(2.68), None, Some(-1.13)])
    );

    let input: ArrayRef = Arc::new(Float64Array::from(vec![1.25]));
    let positions: ArrayRef = Arc::new(Int32Array::from(vec![i32::MAX]));
    assert!(certified(&[input.clone(), positions.clone()], false, false).is_none());
    let output = certified(&[input.clone(), positions], true, false)
        .unwrap()
        .unwrap();
    assert_eq!(output.as_ref(), &Float64Array::from(vec![1.25]));
    let positions: ArrayRef = Arc::new(Int32Array::from(vec![i32::MIN]));
    assert!(certified(&[input, positions], true, false).is_none());
}

#[cfg(test)]
#[test]
fn bounded_rounding_keeps_midpoints_and_truncation_carries_on_the_decimal_path() {
    assert_eq!(bounded_coefficient(2.6749, 2, false), Some((267, 2)));
    assert_eq!(bounded_coefficient(2.675, 2, false), None);
    assert_eq!(bounded_coefficient(-1.2999, 2, true), Some((-129, 2)));
    assert_eq!(bounded_coefficient(5e-19, 18, true), None);
    assert_eq!(bounded_coefficient(1e20, -4, true), None);
    assert_eq!(bounded_coefficient(-0.0, -6, false), Some((0, -6)));
    assert_eq!(bounded_coefficient(f64::NAN, 0, false), None);
}
