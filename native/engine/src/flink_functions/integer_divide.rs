use std::sync::Arc;

use arrow::array::{Array, ArrayRef, PrimitiveArray};
use arrow::datatypes::{DataType, Int16Type, Int32Type, Int64Type, Int8Type};
use arrow::error::ArrowError;
use datafusion::common::{cast::as_primitive_array, exec_err, Result};
use datafusion::logical_expr::function::Hint;
use datafusion::logical_expr::ScalarUDF;

pub(crate) fn function(types: &[DataType]) -> Option<ScalarUDF> {
    if types.len() != 2
        || !types
            .iter()
            .all(|t| t.is_signed_integer() || *t == DataType::Null)
    {
        return None;
    }
    let datatype = [
        DataType::Int64,
        DataType::Int32,
        DataType::Int16,
        DataType::Int8,
    ]
    .into_iter()
    .find(|t| types.contains(t))?;
    Some(super::udf_with_hints(
        "flink_integer_divide",
        vec![datatype.clone(); 2],
        datatype,
        divide,
        vec![Hint::Pad, Hint::AcceptsSingular],
    ))
}

fn divide(args: &[ArrayRef]) -> Result<ArrayRef> {
    #[cfg(target_arch = "x86_64")]
    if args[0].data_type() == &DataType::Int32
        && args[0].len() >= 32
        && args[1].len() == 1
        && !args[1].is_null(0)
    {
        let divisor = as_primitive_array::<Int32Type>(&args[1])?.value(0);
        if !matches!(divisor, -1..=1) && std::is_x86_feature_detected!("avx2") {
            let left = as_primitive_array::<Int32Type>(&args[0])?;
            // SAFETY: AVX2 is available, and the divisor is neither zero nor a unit.
            let values = unsafe { divide_i32_avx2(left.values(), divisor) };
            return Ok(Arc::new(PrimitiveArray::<Int32Type>::new(
                values.into(),
                left.nulls().cloned(),
            )));
        }
    }
    macro_rules! divide {
        ($t:ty) => {{
            let left = as_primitive_array::<$t>(&args[0])?;
            let right = as_primitive_array::<$t>(&args[1])?;
            if right.len() == 1 {
                if right.is_null(0) {
                    Arc::new(PrimitiveArray::<$t>::new_null(left.len()))
                } else {
                    match right.value(0) {
                        0 if left.len() != left.null_count() => {
                            return Err(ArrowError::DivideByZero.into());
                        }
                        0 | 1 => Arc::clone(&args[0]),
                        -1 => Arc::new(left.unary::<_, $t>(|value| value.wrapping_neg())),
                        divisor => Arc::new(left.unary::<_, $t>(|value| value / divisor)),
                    }
                }
            } else {
                Arc::new(arrow::compute::kernels::arity::try_binary::<_, _, _, $t>(
                    left,
                    right,
                    |a, b| {
                        if b == 0 {
                            Err(ArrowError::DivideByZero)
                        } else {
                            Ok(a.wrapping_div(b))
                        }
                    },
                )?)
            }
        }};
    }
    Ok(match args[0].data_type() {
        DataType::Int8 => divide!(Int8Type),
        DataType::Int16 => divide!(Int16Type),
        DataType::Int32 => divide!(Int32Type),
        DataType::Int64 => divide!(Int64Type),
        other => return exec_err!("integer division input {other}"),
    })
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn divide_i32_avx2(values: &[i32], divisor: i32) -> Vec<i32> {
    use std::arch::x86_64::{
        _mm256_cvtepi32_pd, _mm256_cvttpd_epi32, _mm256_div_pd, _mm256_set1_pd, _mm_loadu_si128,
        _mm_storeu_si128,
    };

    // i32 operands and integral quotients are exact in f64. A nonintegral quotient is
    // at least 1/abs(divisor) from an integer, while rounding changes it by less than
    // 2^-20/abs(divisor). Truncating therefore gives the same signed integer quotient.
    let divisor_vector = _mm256_set1_pd(f64::from(divisor));
    let mut output = Vec::<i32>::with_capacity(values.len());
    let mut chunks = values.chunks_exact(4);
    for chunk in chunks.by_ref() {
        // SAFETY: Each source chunk contains four i32s. The output has reserved space
        // for every input value, and the unaligned store initializes the next four.
        unsafe {
            let input = _mm_loadu_si128(chunk.as_ptr().cast());
            let quotient = _mm256_div_pd(_mm256_cvtepi32_pd(input), divisor_vector);
            let next = output.len();
            _mm_storeu_si128(
                output.as_mut_ptr().add(next).cast(),
                _mm256_cvttpd_epi32(quotient),
            );
            output.set_len(next + 4);
        }
    }
    output.extend(chunks.remainder().iter().map(|&value| value / divisor));
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, Int64Array};

    #[test]
    fn singular_divisor_handles_slices_nulls_and_signed_edges() {
        let input = Int32Array::from_iter(
            [
                Some(0),
                Some(i32::MIN),
                Some(i32::MAX),
                None,
                Some(15),
                Some(-16),
            ]
            .into_iter()
            .cycle()
            .take(67),
        )
        .slice(1, 65);
        let expected = |divisor: Option<i32>| {
            Int32Array::from_iter(input.iter().map(|value| {
                value
                    .zip(divisor)
                    .map(|(value, divisor)| value.wrapping_div(divisor))
            }))
        };
        for divisor in [None, Some(1), Some(-1), Some(15), Some(-15), Some(i32::MIN)] {
            let left: ArrayRef = Arc::new(input.clone());
            let right: ArrayRef = Arc::new(Int32Array::from(vec![divisor]));
            assert_eq!(divide(&[left, right]).unwrap().as_ref(), &expected(divisor));
        }
        let zero: ArrayRef = Arc::new(Int32Array::from(vec![0]));
        let missing: ArrayRef = Arc::new(Int32Array::new_null(13));
        let result = divide(&[Arc::clone(&missing), Arc::clone(&zero)]).unwrap();
        assert!(Arc::ptr_eq(&result, &missing));
        assert!(divide(&[Arc::new(input), zero]).is_err());
    }

    #[test]
    fn wraps_only_overflow_and_preserves_null_and_zero_errors() {
        let left: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(i64::MIN),
            Some(-7),
            None,
            Some(3),
        ]));
        let right: ArrayRef = Arc::new(Int64Array::from(vec![Some(-1), Some(2), Some(0), None]));
        let result = divide(&[left, right]).unwrap();
        assert_eq!(
            as_primitive_array::<Int64Type>(&result).unwrap(),
            &Int64Array::from(vec![Some(i64::MIN), Some(-3), None, None])
        );
        assert!(divide(&[
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![0]))
        ])
        .is_err());
    }
}
