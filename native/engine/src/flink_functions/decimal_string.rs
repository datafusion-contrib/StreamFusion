use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Decimal128Array, Int64Array, StringArray};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::DataType;
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

pub(crate) fn function() -> ScalarUDF {
    formatter(DecimalRounding::None, false)
}

pub(super) fn rounded(ceil: bool) -> ScalarUDF {
    formatter(rounding_mode(ceil), false)
}

pub(super) fn rounded_integer(ceil: bool) -> ScalarUDF {
    formatter(rounding_mode(ceil), true)
}

fn rounding_mode(ceil: bool) -> DecimalRounding {
    if ceil {
        DecimalRounding::Ceil
    } else {
        DecimalRounding::Floor
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum DecimalRounding {
    None,
    Floor,
    Ceil,
}

fn formatter(rounding: DecimalRounding, integer: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(DecimalString {
        signature: Signature::any(1, Volatility::Immutable),
        rounding,
        integer,
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct DecimalString {
    signature: Signature,
    rounding: DecimalRounding,
    integer: bool,
}

impl ScalarUDFImpl for DecimalString {
    fn name(&self) -> &str {
        match (self.rounding, self.integer) {
            (DecimalRounding::None, _) => "flink_decimal_to_string",
            (DecimalRounding::Floor, false) => "flink_decimal_floor_to_string",
            (DecimalRounding::Ceil, false) => "flink_decimal_ceil_to_string",
            (DecimalRounding::Floor, true) => "flink_decimal_floor_to_integer",
            (DecimalRounding::Ceil, true) => "flink_decimal_ceil_to_integer",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [DataType::Decimal128(_, 0..=38)] => Ok(if self.integer {
                DataType::Int64
            } else {
                DataType::Utf8
            }),
            _ => exec_err!("Decimal formatting expects a Flink DECIMAL"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match args.args.as_slice() {
            [ColumnarValue::Array(input)] => Ok(ColumnarValue::Array(self.evaluate(input)?)),
            [ColumnarValue::Scalar(input)] => Ok(ColumnarValue::Scalar(
                ScalarValue::try_from_array(&self.evaluate(&input.to_array()?)?, 0)?,
            )),
            _ => exec_err!("Decimal formatting expects one argument"),
        }
    }
}

impl DecimalString {
    fn evaluate(&self, input: &ArrayRef) -> Result<ArrayRef> {
        if !self.integer {
            return format(input, self.rounding);
        }
        let input = input.as_any().downcast_ref::<Decimal128Array>().unwrap();
        let divisor = 10_i128.pow(input.scale() as u32);
        // DecimalDataUtils.castToIntegral uses BigDecimal.longValue after rounding.
        Ok(Arc::new(
            input
                .iter()
                .map(|value| {
                    value.map(|value| round_integral(value, divisor, self.rounding) as i64)
                })
                .collect::<Int64Array>(),
        ))
    }
}

fn round_integral(value: i128, divisor: i128, rounding: DecimalRounding) -> i128 {
    if divisor == 1 {
        return value;
    }
    let quotient = value / divisor;
    let remainder = value % divisor;
    match rounding {
        DecimalRounding::Floor => quotient - i128::from(remainder < 0),
        DecimalRounding::Ceil => quotient + i128::from(remainder > 0),
        DecimalRounding::None => unreachable!("unrounded DECIMAL uses divisor one"),
    }
}

fn format(input: &ArrayRef, rounding: DecimalRounding) -> Result<ArrayRef> {
    let input = input.as_any().downcast_ref::<Decimal128Array>().unwrap();
    let DataType::Decimal128(precision, scale) = input.data_type() else {
        unreachable!()
    };
    let (scale, divisor) = match rounding {
        DecimalRounding::None => (*scale as usize, 1),
        _ => (0, 10_i128.pow(*scale as u32)),
    };
    let mut offsets = Vec::with_capacity(input.len() + 1);
    offsets.push(0_i32);
    let mut bytes = Vec::with_capacity(
        input
            .len()
            .saturating_mul(usize::from(*precision).max(scale + 1) + 2),
    );
    let mut digits = itoa::Buffer::new();
    let mut text = [b'0'; 80];
    for value in input {
        let Some(value) = value else {
            offsets.push(*offsets.last().unwrap());
            continue;
        };
        let value = round_integral(value, divisor, rounding);
        let coefficient = match u64::try_from(value.unsigned_abs()) {
            Ok(value) => digits.format(value),
            Err(_) => digits.format(value.unsigned_abs()),
        };
        let sign = usize::from(value < 0);
        text[0] = b'-';
        let end = if scale == 0 {
            text[sign..sign + coefficient.len()].copy_from_slice(coefficient.as_bytes());
            sign + coefficient.len()
        } else if coefficient.len() > scale {
            let split = coefficient.len() - scale;
            text[sign..sign + split].copy_from_slice(&coefficient.as_bytes()[..split]);
            text[sign + split] = b'.';
            text[sign + split + 1..sign + coefficient.len() + 1]
                .copy_from_slice(&coefficient.as_bytes()[split..]);
            sign + coefficient.len() + 1
        } else {
            text[sign] = b'0';
            text[sign + 1] = b'.';
            let end = sign + scale + 2;
            let start = end - coefficient.len();
            text[sign + 2..start].fill(b'0');
            text[start..end].copy_from_slice(coefficient.as_bytes());
            end
        };
        bytes.extend_from_slice(&text[..end]);
        let Ok(offset) = i32::try_from(bytes.len()) else {
            return exec_err!("Decimal string batch exceeds Arrow UTF-8 offset capacity");
        };
        offsets.push(offset);
    }
    Ok(Arc::new(StringArray::new(
        OffsetBuffer::new(offsets.into()),
        bytes.into(),
        input.nulls().cloned(),
    )))
}
