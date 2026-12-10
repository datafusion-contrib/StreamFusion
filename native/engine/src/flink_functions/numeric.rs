use crate::expression_protocol::scalar_op;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, PrimitiveArray};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{ArrowPrimitiveType, DataType, Float32Type, Float64Type};
use datafusion::common::{cast::as_primitive_array, Result};
use datafusion::logical_expr::{function::Hint, ScalarUDF, Volatility};

pub(crate) fn comparison(op: i64, types: &[DataType]) -> Option<ScalarUDF> {
    if types.len() != 2
        || !types
            .iter()
            .any(|t| matches!(t, DataType::Float32 | DataType::Float64))
        || !types.iter().all(|t| {
            t.is_integer() || matches!(t, DataType::Float32 | DataType::Float64 | DataType::Null)
        })
    {
        return None;
    }
    // Java promotes primitive operands to double if either is double, otherwise to float.
    let datatype = if types.contains(&DataType::Float64) {
        DataType::Float64
    } else {
        DataType::Float32
    };
    Some(datafusion::logical_expr::create_udf(
        &format!("flink_float_comparison_{op}"),
        vec![datatype; 2],
        DataType::Boolean,
        Volatility::Immutable,
        Arc::new(datafusion::functions::utils::make_scalar_function(
            move |args| compare(args, op),
            vec![Hint::AcceptsSingular; 2],
        )),
    ))
}

fn compare(args: &[ArrayRef], op: i64) -> Result<ArrayRef> {
    macro_rules! compare {
        ($t:ty) => {{
            let left = as_primitive_array::<$t>(&args[0])?;
            let right = as_primitive_array::<$t>(&args[1])?;
            match op {
                scalar_op::GREATER_THAN => compare_values(left, right, |a, b| a > b),
                scalar_op::GREATER_OR_EQUAL => compare_values(left, right, |a, b| a >= b),
                scalar_op::LESS_THAN => compare_values(left, right, |a, b| a < b),
                scalar_op::LESS_OR_EQUAL => compare_values(left, right, |a, b| a <= b),
                scalar_op::EQUAL => compare_values(left, right, |a, b| a == b),
                scalar_op::NOT_EQUAL => compare_values(left, right, |a, b| a != b),
                _ => unreachable!("floating comparison opcode"),
            }
        }};
    }
    Ok(Arc::new(match args[0].data_type() {
        DataType::Float32 => compare!(Float32Type),
        DataType::Float64 => compare!(Float64Type),
        _ => unreachable!("floating comparison input"),
    }))
}

fn compare_values<T: ArrowPrimitiveType>(
    left: &PrimitiveArray<T>,
    right: &PrimitiveArray<T>,
    compare: impl Fn(T::Native, T::Native) -> bool,
) -> BooleanArray {
    if left.is_empty() || right.is_empty() {
        return BooleanArray::new_null(0);
    }
    let (values, nulls) = if left.len() == right.len() {
        (
            BooleanBuffer::collect_bool(left.len(), |i| compare(left.value(i), right.value(i))),
            NullBuffer::union(left.nulls(), right.nulls()),
        )
    } else if left.len() == 1 {
        if left.is_null(0) {
            return BooleanArray::new_null(right.len());
        }
        let scalar = left.value(0);
        (
            BooleanBuffer::collect_bool(right.len(), |i| compare(scalar, right.value(i))),
            right.nulls().cloned(),
        )
    } else {
        debug_assert_eq!(right.len(), 1);
        if right.is_null(0) {
            return BooleanArray::new_null(left.len());
        }
        let scalar = right.value(0);
        (
            BooleanBuffer::collect_bool(left.len(), |i| compare(left.value(i), scalar)),
            left.nulls().cloned(),
        )
    };
    BooleanArray::new(values, nulls)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Float64Array;

    #[test]
    fn primitive_order_handles_scalar_operands_slices_and_nulls() {
        let values = Float64Array::from(vec![
            Some(f64::INFINITY),
            Some(-0.0),
            Some(f64::NAN),
            None,
            Some(-1.0),
            Some(1.0),
        ])
        .slice(1, 5);
        let zero = Float64Array::from(vec![0.0]);
        assert_eq!(
            compare_values(&values, &zero, |a, b| a == b),
            BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(false),
                Some(false)
            ]),
        );
        assert_eq!(
            compare_values(&zero, &values, |a, b| a < b),
            BooleanArray::from(vec![
                Some(false),
                Some(false),
                None,
                Some(false),
                Some(true)
            ]),
        );
        let null = Float64Array::from(vec![None]);
        assert_eq!(
            compare_values(&values, &null, |a, b| a < b),
            BooleanArray::new_null(5),
        );
        assert!(compare_values(&zero, &values.slice(0, 0), |a, b| a == b).is_empty());
    }
}
