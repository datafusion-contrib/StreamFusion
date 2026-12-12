use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Decimal128Array, Int16Array, Int32Array, Int64Array, Int8Array, StringBuilder,
};
use arrow::datatypes::{DataType, Decimal128Type, DecimalType};

/// A final STRING consumer can retain each value's runtime scale without constructing
/// Java DecimalData. Exceptional scales keep the existing whole-batch JVM evaluation.
pub(crate) fn evaluate(arrays: &[ArrayRef], truncate: bool) -> Option<ArrayRef> {
    let (values, positions) = rounding_input(arrays)?;
    let precision = values.precision();
    let scale = values.scale();
    let mut output = StringBuilder::with_capacity(values.len(), values.len() * 16);
    for (value, position) in values.iter().zip(positions) {
        let result = value
            .zip(position)
            .and_then(|(value, position)| round(value, precision, scale, position, truncate));
        match result {
            Some((value, precision, scale)) => {
                output.append_value(Decimal128Type::format_decimal(value, precision, scale));
            }
            None => output.append_null(),
        }
    }
    Some(Arc::new(output.finish()))
}

/// An explicit DECIMAL cast consumes the row's actual rounded scale before fixing
/// the Arrow output metadata. The intermediate declared SQL type is never materialized.
pub(crate) fn normalize(
    arrays: &[ArrayRef],
    truncate: bool,
    precision: u8,
    scale: i8,
) -> Option<ArrayRef> {
    use streamfusion_bridge::jdk_decimal::DecimalRescale;

    let (values, positions) = rounding_input(arrays)?;
    let source_precision = values.precision();
    let source_scale = values.scale();
    let rescale = (0..=source_scale)
        .map(|s| DecimalRescale::new(i16::from(s), precision, scale))
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let output = values
        .iter()
        .zip(positions)
        .map(|(value, position)| {
            let (value, position) = value.zip(position)?;
            let (rounded, _, rounded_scale) =
                round(value, source_precision, source_scale, position, truncate)?;
            rescale[rounded_scale as usize].narrow(rounded)
        })
        .collect::<Decimal128Array>()
        .with_precision_and_scale(precision, scale)
        .ok()?;
    Some(Arc::new(output))
}

/// Flink truncates DecimalData toward zero and takes the low bits at the requested width.
pub(crate) fn cast_integral(
    arrays: &[ArrayRef],
    truncate: bool,
    target: &DataType,
) -> Option<ArrayRef> {
    let (values, positions) = rounding_input(arrays)?;
    let precision = values.precision();
    let scale = values.scale();
    let rounded = values.iter().zip(positions).map(|(value, position)| {
        let (value, position) = value.zip(position)?;
        let (unscaled, _, actual_scale) = round(value, precision, scale, position, truncate)?;
        Some((unscaled / 10_i128.pow(actual_scale as u32)) as i64)
    });
    Some(match target {
        DataType::Int64 => Arc::new(rounded.collect::<Int64Array>()),
        DataType::Int32 => Arc::new(
            rounded
                .map(|value| value.map(|n| n as i32))
                .collect::<Int32Array>(),
        ),
        DataType::Int16 => Arc::new(
            rounded
                .map(|value| value.map(|n| n as i16))
                .collect::<Int16Array>(),
        ),
        DataType::Int8 => Arc::new(
            rounded
                .map(|value| value.map(|n| n as i8))
                .collect::<Int8Array>(),
        ),
        _ => return None,
    })
}

fn rounding_input(arrays: &[ArrayRef]) -> Option<(&Decimal128Array, &Int32Array)> {
    let [values, positions] = arrays else {
        return None;
    };
    let values = values.as_any().downcast_ref::<Decimal128Array>()?;
    let positions = positions.as_any().downcast_ref::<Int32Array>()?;
    if values.len() != positions.len()
        || values.scale() < 0
        || values.scale() > values.precision() as i8
    {
        return None;
    }
    if values.iter().zip(positions).any(|(value, position)| {
        value.is_some_and(|value| value != 0) && position.is_some_and(|position| position < -1024)
    }) {
        return None;
    }
    Some((values, positions))
}

fn round(
    value: i128,
    precision: u8,
    scale: i8,
    position: i32,
    truncate: bool,
) -> Option<(i128, u8, i8)> {
    if position >= scale as i32 {
        return Some((value, precision, scale));
    }
    let output_scale = position.max(0) as i8;
    let output_precision = if position < 0 {
        (1 + precision - scale as u8).min(38)
    } else {
        1 + precision - scale as u8 + position as u8
    };
    if value == 0 {
        // The JDK saturates out-of-range metadata while moving a zero's decimal point.
        return Some((0, output_precision, output_scale));
    }
    let rounded = match 10_i128.checked_pow((scale as i32 - position) as u32) {
        None => 0,
        Some(divisor) => {
            let quotient = value / divisor;
            quotient
                + if !truncate && (value % divisor).abs() >= divisor / 2 {
                    value.signum()
                } else {
                    0
                }
        }
    };
    let unscaled = if rounded == 0 {
        0
    } else {
        rounded.checked_mul(10_i128.checked_pow((output_scale as i32 - position) as u32)?)?
    };
    let limit = 10_i128.pow(output_precision as u32);
    (unscaled > -limit && unscaled < limit).then_some((unscaled, output_precision, output_scale))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;

    fn input(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        )
    }

    #[test]
    fn decimal_cast_rescales_the_runtime_result_and_retains_both_overflow_checks() {
        let values = input(
            vec![
                Some(1449),
                Some(-1449),
                Some(1449),
                Some(12399),
                None,
                Some(999999),
            ],
            6,
            3,
        );
        let positions: ArrayRef = Arc::new(Int32Array::from(vec![2, 2, 3, -2, -1, 0]));
        let arrays = [values, positions];
        let rounded = normalize(&arrays, false, 4, 1).unwrap();
        assert_eq!(
            rounded.as_ref(),
            input(
                vec![Some(15), Some(-15), Some(14), Some(0), None, None],
                4,
                1
            )
            .as_ref()
        );
        let truncated = normalize(&arrays, true, 4, 1).unwrap();
        assert_eq!(
            truncated.as_ref(),
            input(
                vec![Some(14), Some(-14), Some(14), Some(0), None, Some(9990)],
                4,
                1
            )
            .as_ref()
        );
        let extreme: ArrayRef = Arc::new(Int32Array::from(vec![i32::MIN]));
        assert!(normalize(&[arrays[0].slice(0, 1), extreme], false, 4, 1).is_none());
    }

    #[test]
    fn integral_cast_truncates_the_effective_scale_and_wraps_at_the_target_width() {
        let arrays = [
            input(vec![Some(12_999), Some(-12_999), Some(25_599), None], 7, 2),
            Arc::new(Int32Array::from(vec![1, 1, 0, -39])) as ArrayRef,
        ];
        let rounded = cast_integral(&arrays, false, &DataType::Int8).unwrap();
        assert_eq!(
            rounded.as_ref(),
            &Int8Array::from(vec![Some(-126), Some(126), Some(0), None]),
        );
        let truncated = cast_integral(&arrays, true, &DataType::Int8).unwrap();
        assert_eq!(
            truncated.as_ref(),
            &Int8Array::from(vec![Some(-127), Some(127), Some(-1), None]),
        );
    }

    #[test]
    fn runtime_scale_preserves_ties_sign_padding_nulls_and_slices() {
        let values = input(
            vec![
                Some(1),
                Some(123455),
                Some(-123455),
                Some(5),
                Some(0),
                None,
                Some(7),
            ],
            20,
            3,
        );
        let positions: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(0),
            Some(2),
            Some(2),
            Some(2),
            Some(9),
            Some(i32::MIN),
            None,
        ]));
        let arrays = [values.slice(1, 6), positions.slice(1, 6)];
        let rounded = evaluate(&arrays, false).unwrap();
        assert_eq!(
            rounded.as_ref(),
            &StringArray::from(vec![
                Some("123.46"),
                Some("-123.46"),
                Some("0.01"),
                Some("0.000"),
                None,
                None
            ])
        );
        let truncated = evaluate(&arrays, true).unwrap();
        assert_eq!(
            truncated.as_ref(),
            &StringArray::from(vec![
                Some("123.45"),
                Some("-123.45"),
                Some("0.00"),
                Some("0.000"),
                None,
                None
            ])
        );
    }

    #[test]
    fn precision_overflow_and_large_negative_positions_follow_decimal_metadata() {
        let max = 10_i128.pow(38) - 1;
        assert_eq!(round(max, 38, 0, -1, false), None);
        assert_eq!(round(-max, 38, 0, -1, false), None);
        assert_eq!(round(max, 38, 0, -1, true), Some((max - 9, 38, 0)));
        assert_eq!(round(max, 38, 38, -38, false), Some((0, 1, 0)));
        assert_eq!(round(99999, 5, 2, -3, false), Some((1000, 4, 0)));
        assert_eq!(round(-99999, 5, 2, -3, true), Some((0, 4, 0)));
        assert_eq!(round(max, 38, 0, -1024, true), Some((0, 38, 0)));
        assert_eq!(round(0, 38, 38, i32::MIN, false), Some((0, 1, 0)));
        assert_eq!(round(0, 38, 38, i32::MAX, true), Some((0, 38, 38)));
    }

    #[test]
    fn exceptional_nonnull_positions_leave_the_entire_batch_to_flink() {
        let arrays = [
            input(vec![Some(0), Some(1234)], 20, 3),
            Arc::new(Int32Array::from(vec![2, i32::MIN])) as ArrayRef,
        ];
        assert!(evaluate(&arrays, false).is_none());
        assert!(evaluate(&arrays, true).is_none());
    }
}
